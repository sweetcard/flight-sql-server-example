#!/bin/bash
version=1.4.0
cd ..
docker buildx build --builder localbuilder --platform "linux/amd64,linux/arm64" \
        -f Dockerfile-stage \
        --push -t 192.168.0.216:8080/rockettable/feibiao-sc-engine:${version} .
