#!/bin/bash

# 设置 Go 环境变量
export GOOS=linux
export GOARCH=amd64
export CGO_ENABLED=0

# 版本信息
VERSION="v0.4.0"
BUILD_TIME=$(date "+%F %T")
COMMIT_ID=$(git rev-parse HEAD)

# 编译参数
LDFLAGS="-X 'main.Version=${VERSION}' \
         -X 'main.BuildTime=${BUILD_TIME}' \
         -X 'main.CommitID=${COMMIT_ID}' \
         -w -s"

# 清理旧文件
rm -rf build/
mkdir -p build/

# 编译
echo "Building for Linux..."
go build -ldflags "${LDFLAGS}" -o build/tiger-server

# 添加执行权限
chmod +x build/tiger-server

echo "Build complete: build/tiger-server"
echo "Version: ${VERSION}"
echo "Build time: ${BUILD_TIME}"
echo "Commit ID: ${COMMIT_ID}"