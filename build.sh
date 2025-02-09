#!/bin/bash

# 设置 Go 环境变量
export GOOS=linux
export GOARCH=amd64
export CGO_ENABLED=0

# 服务信息
SERVICE_NAME="tiger-server"
VERSION_FILE=".version"

# 读取或初始化版本号
if [ -f "$VERSION_FILE" ]; then
    CURRENT_VERSION=$(cat $VERSION_FILE)
    # 增加最后一位版本号
    BUILD_NUMBER=$((${CURRENT_VERSION##*.} + 1))
    VERSION="v1.2.${BUILD_NUMBER}"
else
    BUILD_NUMBER=1
    VERSION="v1.2.1"
fi

# 保存新版本号
echo "1.2.${BUILD_NUMBER}" > $VERSION_FILE

# 获取当前时间
BUILD_TIME=$(date "+%F %T")
# 获取当前 git commit id
COMMIT_ID=$(git rev-parse HEAD)

# 编译参数 (-w 去掉调试信息 -s 去掉符号表)
LDFLAGS="-w -s \
         -X 'pkg/config.Version=${VERSION}' \
         -X 'pkg/config.BuildTime=${BUILD_TIME}' \
         -X 'pkg/config.CommitID=${COMMIT_ID}' \
         -extldflags '-static'"

# 清理旧文件
rm -rf build/
mkdir -p build/

echo "Building ${SERVICE_NAME}..."

# 检查依赖
echo "Checking dependencies..."
go mod tidy

# 编译并压缩
echo "Building for Linux..."
go build -trimpath -ldflags "${LDFLAGS}" -o build/${SERVICE_NAME}

upx --best --lzma build/${SERVICE_NAME}

# 添加执行权限
chmod +x build/${SERVICE_NAME}

# 复制配置文件
cp config/config.json build/

echo "Build complete: build/${SERVICE_NAME}"
echo "Version: ${VERSION}"
echo "Build time: ${BUILD_TIME}"
echo "Commit ID: ${COMMIT_ID}"
