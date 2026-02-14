"""Docker and deployment fix validation tests.

These tests verify Dockerfile fixes offline (without Docker build).
They parse Dockerfiles and scripts to validate:
- H09: VIRTUAL_ENV is defined before use
- H10: HEALTHCHECK has default password
- M16: All Dockerfiles have HEALTHCHECK
- M11: Shell scripts quote variables properly
- H12: CI workflow doesn't use @master for actions
"""

import os
import re
import pytest

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _read_file(relative_path):
    """Read a file from the project root."""
    path = os.path.join(PROJECT_ROOT, relative_path)
    if not os.path.exists(path):
        pytest.skip(f"File not found: {relative_path}")
    with open(path) as f:
        return f.read()


class TestH09VirtualEnvDefined:
    """H09: VIRTUAL_ENV must be defined before it is used in ENV PATH."""

    @pytest.mark.parametrize("dockerfile", [
        "Dockerfile",
        "Dockerfile.ci",
    ])
    def test_virtual_env_defined_before_path(self, dockerfile):
        """VIRTUAL_ENV should be set via ENV before PATH uses it."""
        content = _read_file(dockerfile)
        lines = content.split("\n")

        virtual_env_defined = False
        for line in lines:
            stripped = line.strip()
            # Check if VIRTUAL_ENV is defined
            if re.match(r'^ENV\s+VIRTUAL_ENV\s*=', stripped):
                virtual_env_defined = True
            # Check if VIRTUAL_ENV is used in PATH
            if '${VIRTUAL_ENV}' in stripped and 'PATH' in stripped:
                assert virtual_env_defined, (
                    f"{dockerfile}: VIRTUAL_ENV is used in PATH but was never "
                    f"defined via ENV. Line: {stripped}"
                )
                break


class TestH10HealthcheckDefaults:
    """H10: HEALTHCHECK must have default password value."""

    @pytest.mark.parametrize("dockerfile", [
        "Dockerfile",
        "Dockerfile-slim.ci",
        "Dockerfile-stage",
    ])
    def test_healthcheck_has_password_default(self, dockerfile):
        """HEALTHCHECK should use ${FLIGHT_PASSWORD:-default} not bare ${FLIGHT_PASSWORD}."""
        content = _read_file(dockerfile)
        if "HEALTHCHECK" not in content:
            pytest.skip(f"{dockerfile} has no HEALTHCHECK")

        # Find HEALTHCHECK block
        hc_match = re.search(r'HEALTHCHECK.*?(?=\n[A-Z]|\Z)', content, re.DOTALL)
        if not hc_match:
            pytest.skip("Could not parse HEALTHCHECK")

        hc_block = hc_match.group(0)
        # Check that FLIGHT_PASSWORD has a default value
        assert "FLIGHT_PASSWORD:-" in hc_block or "FLIGHT_PASSWORD:=" in hc_block, (
            f"{dockerfile}: HEALTHCHECK uses FLIGHT_PASSWORD without default value. "
            f"Container will have failing healthcheck if env var is not set."
        )


class TestM16AllDockerfilesHaveHealthcheck:
    """M16: All production Dockerfiles should have HEALTHCHECK."""

    @pytest.mark.parametrize("dockerfile", [
        "Dockerfile",
        "Dockerfile.ci",
        "Dockerfile-slim.ci",
        "Dockerfile-stage",
    ])
    def test_has_healthcheck(self, dockerfile):
        """Each Dockerfile should contain a HEALTHCHECK instruction."""
        content = _read_file(dockerfile)
        assert "HEALTHCHECK" in content, (
            f"{dockerfile} has no HEALTHCHECK instruction"
        )


class TestH12CIPinnedActions:
    """H12: CI workflow should not use @master for third-party actions."""

    def test_no_master_branch_actions(self):
        """Third-party GitHub Actions should use pinned versions, not @master."""
        content = _read_file(".github/workflows/build-docker-images.yml")
        lines = content.split("\n")
        for i, line in enumerate(lines, 1):
            if "uses:" in line and "@master" in line:
                pytest.fail(
                    f"Line {i}: Action uses @master branch: {line.strip()}. "
                    f"Pin to a specific version or commit hash."
                )


class TestM11ScriptQuoting:
    """M11: Shell scripts should quote variables to handle spaces."""

    def test_start_script_pushd_quoted(self):
        """pushd should use quoted variable."""
        content = _read_file("scripts/start_flight_sql.sh")
        # Look for unquoted pushd
        for line in content.split("\n"):
            stripped = line.strip()
            if stripped.startswith("pushd ") and "${" in stripped:
                # Check if the variable is quoted
                assert '"' in stripped, (
                    f"Unquoted variable in pushd: {stripped}"
                )
