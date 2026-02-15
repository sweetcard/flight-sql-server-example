//
// Created by Philip Moore on 11/14/22.
//
#include "include/flight_sql_security.h"
#include <arrow/util/logging.h>

namespace fs = std::filesystem;

namespace arrow {
    namespace flight {

        const std::string kJWTIssuer = "flight_sql";
        const int kJWTExpiration = 3600;
        const std::string kValidUsername = "flight_username";
        const std::string kBasicPrefix = "Basic ";
        const std::string kBearerPrefix = "Bearer ";
        const std::string kAuthHeader = "authorization";

        // ----------------------------------------
        Status SecurityUtilities::FlightServerTlsCertificates(const fs::path &cert_path,
                                                              const fs::path &key_path,
                                                              std::vector<CertKeyPair> *out) {
            ARROW_LOG(INFO) << "Using TLS Cert file: " << cert_path.string();
            ARROW_LOG(INFO) << "Using TLS Key file: " << key_path.string();

            *out = std::vector<CertKeyPair>();
            try {
                std::ifstream cert_file(cert_path);
                if (!cert_file) {
                    return Status::IOError("Could not open certificate: " + cert_path.string());
                }
                std::stringstream cert;
                cert << cert_file.rdbuf();

                std::ifstream key_file(key_path);
                if (!key_file) {
                    return Status::IOError("Could not open key: " + key_path.string());
                }
                std::stringstream key;
                key << key_file.rdbuf();

                out->push_back(CertKeyPair{cert.str(), key.str()});
            } catch (const std::ifstream::failure &e) {
                return Status::IOError(e.what());
            }
            return Status::OK();
        }

        Status SecurityUtilities::FlightServerMtlsCACertificate(const std::string &cert_path,
                                                                std::string *out) {
            try {
                std::ifstream cert_file(cert_path);
                if (!cert_file) {
                    return Status::IOError("Could not open MTLS CA certificate: " + cert_path);
                }
                std::stringstream cert;
                cert << cert_file.rdbuf();

                *out = cert.str();
            } catch (const std::ifstream::failure &e) {
                return Status::IOError(e.what());
            }
            return Status::OK();
        }

        // Function to look in CallHeaders for a key that has a value starting with prefix and
        // return the rest of the value after the prefix.
        std::string SecurityUtilities::FindKeyValPrefixInCallHeaders(const CallHeaders &incoming_headers,
                                                                     const std::string &key,
                                                                     const std::string &prefix) {
            // Lambda function to compare characters without case sensitivity.
            auto char_compare = [](const char &char1, const char &char2) {
                return (::toupper(char1) == ::toupper(char2));
            };

            auto iter = incoming_headers.find(key);
            if (iter == incoming_headers.end()) {
                return "";
            }
            const std::string val(iter->second);
            if (val.size() > prefix.length()) {
                if (std::equal(val.begin(), val.begin() + prefix.length(), prefix.begin(),
                               char_compare)) {
                    return val.substr(prefix.length());
                }
            }
            return "";
        }

        Status SecurityUtilities::GetAuthHeaderType(const CallHeaders &incoming_headers, std::string *out) {
            if (!FindKeyValPrefixInCallHeaders(incoming_headers, kAuthHeader, kBasicPrefix).empty()) {
                *out = "Basic";
            } else if (!FindKeyValPrefixInCallHeaders(incoming_headers, kAuthHeader, kBearerPrefix).empty()) {
                *out = "Bearer";
            } else {
                return MakeFlightError(FlightStatusCode::Unauthenticated,
                                       "Invalid or missing Authorization header");
            }
            return Status::OK();
        }

        void SecurityUtilities::ParseBasicHeader(const CallHeaders &incoming_headers, std::string &username,
                                                 std::string &password) {
            std::string encoded_credentials =
                    FindKeyValPrefixInCallHeaders(incoming_headers, kAuthHeader, kBasicPrefix);
            std::string decoded = arrow::util::base64_decode(encoded_credentials);
            // RFC 7617: credentials = user-id ":" password
            // user-id must not contain ':', but password may.
            auto colon_pos = decoded.find(':');
            if (colon_pos != std::string::npos) {
                username = decoded.substr(0, colon_pos);
                password = decoded.substr(colon_pos + 1);
            } else {
                username = decoded;
                password.clear();
            }
        }

        // ----------------------------------------
        HeaderAuthServerMiddleware::HeaderAuthServerMiddleware(const std::string &username,
                                                               const std::string &secret_key)
                : username_(username), secret_key_(secret_key) {}

        void HeaderAuthServerMiddleware::SendingHeaders(AddCallHeaders *outgoing_headers) {
            auto token = CreateJWTToken();
            outgoing_headers->AddHeader(kAuthHeader, std::string(kBearerPrefix) + token);
        }

        void HeaderAuthServerMiddleware::CallCompleted(const Status &status) {}

        std::string HeaderAuthServerMiddleware::name() const { return "HeaderAuthServerMiddleware"; }

        std::string HeaderAuthServerMiddleware::CreateJWTToken() const {
            auto token = jwt::create()
                    .set_issuer(std::string(kJWTIssuer))
                    .set_type("JWT")
                    .set_id("flight_sql-server-" + boost::uuids::to_string(boost::uuids::random_generator()()))
                    .set_issued_at(std::chrono::system_clock::now())
                    .set_expires_at(std::chrono::system_clock::now() + std::chrono::seconds{kJWTExpiration})
                    .set_payload_claim("username", jwt::claim(username_))
                    .sign(jwt::algorithm::hs256{secret_key_});

            return token;
        }

        // ----------------------------------------
        HeaderAuthServerMiddlewareFactory::HeaderAuthServerMiddlewareFactory(const std::string &username,
                                                                             const std::string &password,
                                                                             const std::string &secret_key)
                : username_(username), password_(password), secret_key_(secret_key) {}

        bool HeaderAuthServerMiddlewareFactory::ConstantTimeCompare(const std::string &a, const std::string &b) {
            if (a.size() != b.size()) return false;
            volatile uint8_t result = 0;
            for (size_t i = 0; i < a.size(); ++i) {
                result |= static_cast<uint8_t>(a[i]) ^ static_cast<uint8_t>(b[i]);
            }
            return result == 0;
        }

        std::string HeaderAuthServerMiddlewareFactory::ExtractPeerAddress(const std::string &peer) {
            auto last_colon = peer.rfind(':');
            if (last_colon != std::string::npos) return peer.substr(0, last_colon);
            return peer;
        }

        Status HeaderAuthServerMiddlewareFactory::StartCall(const CallInfo &info, const ServerCallContext &context,
                                                            std::shared_ptr<ServerMiddleware> *middleware) {
            const CallHeaders &incoming_headers = context.incoming_headers();

            std::string auth_header_type;
            ARROW_RETURN_NOT_OK(SecurityUtilities::GetAuthHeaderType(incoming_headers, &auth_header_type));
            if (auth_header_type == "Bearer") {
                // Bearer requests are handled by the BearerAuthServerMiddlewareFactory
                return Status::OK();
            }
            if (auth_header_type == "Basic") {
                std::string username;
                std::string password;

                SecurityUtilities::ParseBasicHeader(incoming_headers, username, password);
                std::string peer_key = ExtractPeerAddress(context.peer());

                // Check rate limits before credential validation
                {
                    std::lock_guard<std::mutex> guard(rate_limit_mutex_);
                    auto now = std::chrono::steady_clock::now();

                    // Check global lockout first
                    if (now < global_lockout_until_) {
                        ARROW_LOG(WARNING) << "Global login rate limit active, rejecting attempt from " << peer_key;
                        return MakeFlightError(FlightStatusCode::Unauthenticated,
                                               "Too many failed login attempts. Please try again later.");
                    }

                    // Check per-peer lockout
                    auto peer_it = rate_limits_.find(peer_key);
                    if (peer_it != rate_limits_.end()) {
                        if (now < peer_it->second.lockout_until) {
                            ARROW_LOG(WARNING) << "Per-peer rate limit active for " << peer_key;
                            return MakeFlightError(FlightStatusCode::Unauthenticated,
                                                   "Too many failed login attempts. Please try again later.");
                        }
                        // Prune old failures outside the window
                        auto window_start = now - std::chrono::seconds(kRateLimitWindowSeconds);
                        auto &attempts = peer_it->second.failed_attempts;
                        while (!attempts.empty() && attempts.front() < window_start) {
                            attempts.pop_front();
                        }
                    }
                }

                // Use constant-time comparison to prevent timing side-channel attacks
                if (ConstantTimeCompare(username, username_) && ConstantTimeCompare(password, password_)) {
                    *middleware = std::make_shared<HeaderAuthServerMiddleware>(username, secret_key_);
                } else {
                    // Record failure for per-peer and global rate limiting
                    std::lock_guard<std::mutex> guard(rate_limit_mutex_);
                    auto now = std::chrono::steady_clock::now();
                    auto window_start = now - std::chrono::seconds(kRateLimitWindowSeconds);

                    auto &entry = rate_limits_[peer_key];
                    entry.failed_attempts.push_back(now);
                    if (entry.failed_attempts.size() >= kMaxFailedAttempts) {
                        entry.lockout_until = now + std::chrono::seconds(kLockoutSeconds);
                        ARROW_LOG(WARNING) << "Too many failed login attempts from " << peer_key
                                           << " (" << entry.failed_attempts.size() << "), locking out for "
                                           << kLockoutSeconds << "s";
                    }

                    // Update global sliding window
                    global_failed_attempts_.push_back(now);
                    while (!global_failed_attempts_.empty() &&
                           global_failed_attempts_.front() < window_start) {
                        global_failed_attempts_.pop_front();
                    }
                    if (global_failed_attempts_.size() >= kGlobalMaxFailedAttempts) {
                        global_lockout_until_ = now + std::chrono::seconds(kGlobalLockoutSeconds);
                        ARROW_LOG(WARNING) << "Global login rate limit triggered ("
                                           << global_failed_attempts_.size() << " failures in "
                                           << kRateLimitWindowSeconds << "s), locking out all for "
                                           << kGlobalLockoutSeconds << "s";
                        global_failed_attempts_.clear();
                    }

                    // Prune stale peer entries when map grows too large
                    if (rate_limits_.size() > kMaxTrackedPeers) {
                        for (auto it = rate_limits_.begin(); it != rate_limits_.end(); ) {
                            auto &fa = it->second.failed_attempts;
                            while (!fa.empty() && fa.front() < window_start) {
                                fa.pop_front();
                            }
                            if (fa.empty() && it->second.lockout_until <= now) {
                                it = rate_limits_.erase(it);
                            } else {
                                ++it;
                            }
                        }
                    }

                    return MakeFlightError(FlightStatusCode::Unauthenticated, "Invalid credentials");
                }
            }
            return Status::OK();
        }

        // ----------------------------------------
        void BearerAuthServerMiddleware::SendingHeaders(AddCallHeaders *outgoing_headers) {}

        void BearerAuthServerMiddleware::CallCompleted(const Status &status) {}

        std::string BearerAuthServerMiddleware::name() const { return "BearerAuthServerMiddleware"; }

        // ----------------------------------------
        BearerAuthServerMiddlewareFactory::BearerAuthServerMiddlewareFactory(const std::string &secret_key
        ) : secret_key_(secret_key) {}

        Status BearerAuthServerMiddlewareFactory::StartCall(const CallInfo &info, const ServerCallContext &context,
                                                            std::shared_ptr<ServerMiddleware> *middleware) {
            const CallHeaders &incoming_headers = context.incoming_headers();

            auto iter_pair = incoming_headers.equal_range(kAuthHeader);
            if (iter_pair.first == iter_pair.second) {
                // No auth header — let other middleware handle it
                return Status::OK();
            }

            std::string auth_header_type;
            ARROW_RETURN_NOT_OK(SecurityUtilities::GetAuthHeaderType(incoming_headers, &auth_header_type));
            if (auth_header_type != "Bearer") {
                // Not a Bearer request — let other middleware handle it
                return Status::OK();
            }

            std::string bearer_token =
                    SecurityUtilities::FindKeyValPrefixInCallHeaders(incoming_headers, kAuthHeader, kBearerPrefix);

            if (!VerifyToken(bearer_token)) {
                return MakeFlightError(FlightStatusCode::Unauthenticated,
                                       "Invalid bearer token provided");
            }

            *middleware = std::make_shared<BearerAuthServerMiddleware>();
            return Status::OK();
        }

        bool BearerAuthServerMiddlewareFactory::VerifyToken(const std::string &token) const {
            if (token.empty()) {
                return false;
            }
            auto verify = jwt::verify()
                    .allow_algorithm(jwt::algorithm::hs256{secret_key_})
                    .with_issuer(std::string(kJWTIssuer));

            try {
                auto decoded = jwt::decode(token);
                verify.verify(decoded);
                return true;
            }
            catch (const std::exception &e) {
                ARROW_LOG(WARNING) << "Bearer Token verification failed: " << e.what();
                return false;
            }
        }

    }
}
