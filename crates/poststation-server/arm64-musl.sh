#!/bin/bash

cross \
    build \
    --profile=dist \
    --target aarch64-unknown-linux-musl
