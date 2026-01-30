#!/bin/bash
version=1.4.4
cd ..
docker buildx build --builder localbuilder --platform "linux/arm64" \
        -f Dockerfile-stage \
        --push -t 192.168.0.216:8080/rockettable/feibiao-sc-engine:${version} .
