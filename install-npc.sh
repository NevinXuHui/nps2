#!/bin/sh
# Install this project's self-built client packages. No upstream fallback.
set -eu

die() { printf '错误：%s\n' "$*" >&2; exit 1; }
usage() {
  cat <<'EOF'
用法：sh install-npc.sh [选项]
  --download-base URL  自编译发布目录，默认 https://files.nevinxu.site/download
  --server HOST:PORT  NPS 连接地址，例如 118.31.36.236:实际端口
  --vkey KEY          客户端密钥，也可设置 NPC_VKEY 环境变量
  --enroll-token KEY  安装授权码，自动调用 NPS 接口创建客户端并获取 vkey
  --enroll-url URL    注册接口，默认 https://files.nevinxu.site/enroll/client
  --type TYPE         连接类型，默认 tcp
  --service           安装系统服务并启动（默认）
  --install-only      仅安装程序和配置，不创建客户端、不启动服务
  --bin-dir DIR       二进制安装目录，默认 /usr/local/bin
  --config-dir DIR    配置目录，默认 /etc/nps/conf；已有配置保留
  --arch ARCH         手动指定包架构（默认自动识别）
  -h, --help          显示帮助
默认使用安装授权码自动创建客户端，备注为设备 hostname。
同时创建 TCP 隧道，随机分配 19000–19999 中可用端口到本机 127.0.0.1:22。
也可提供 --server 和 --vkey 使用已有客户端。
EOF
}

base=${NPC_DOWNLOAD_BASE:-https://files.nevinxu.site/download}
server=${NPC_SERVER:-}
vkey=${NPC_VKEY:-}
enroll_token=${NPC_ENROLL_TOKEN:-}
enroll_url=${NPC_ENROLL_URL:-https://files.nevinxu.site/enroll/client}
transport=${NPC_TYPE:-}
bin_dir=/usr/local/bin
config_dir=/etc/nps/conf
arch=
service=1
ssh_port=
ssh_host=
while [ "$#" -gt 0 ]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --service) service=1; shift ;;
    --install-only) service=0; shift ;;
    --download-base|--server|--vkey|--enroll-token|--enroll-url|--type|--bin-dir|--config-dir|--arch)
      [ "$#" -ge 2 ] && [ -n "$2" ] || die "$1 需要参数"
      case "$1" in
        --download-base) base=$2 ;; --server) server=$2 ;;
        --vkey) vkey=$2 ;; --type) transport=$2 ;;
        --enroll-token) enroll_token=$2 ;; --enroll-url) enroll_url=$2 ;;
        --bin-dir) bin_dir=$2 ;; --config-dir) config_dir=$2 ;;
        --arch) arch=$2 ;;
      esac
      shift 2 ;;
    *) die "未知选项：$1" ;;
  esac
done
[ -n "$base" ] || die '请用 --download-base 指定自编译包下载目录'
case "$base" in http://*|https://*) ;; *) die '下载目录必须是 http:// 或 https:// 地址' ;; esac
case "$bin_dir" in /*) ;; *) die '--bin-dir 必须是绝对路径' ;; esac
case "$config_dir" in /*) ;; *) die '--config-dir 必须是绝对路径' ;; esac
if [ "$service" -eq 1 ]; then
  [ "$(id -u)" -eq 0 ] || die '安装服务需要 root 权限'
  if [ -n "$vkey" ]; then
    [ -n "$server" ] || die '使用已有 vkey 时需要 --server HOST:PORT'
  else
    [ -n "$enroll_token" ] || die '自动创建客户端需要 --enroll-token 安装授权码（或 NPC_ENROLL_TOKEN）'
    case "$enroll_url" in https://*|http://*) ;; *) die '注册接口必须是 HTTP/HTTPS 地址' ;; esac
  fi
  case "$server" in ''|*:*) ;; *) die '--server 需要包含连接端口' ;; esac
  case "$transport" in ''|tcp|tls|kcp|quic|ws|wss) ;; *) die '不支持的连接类型' ;; esac
fi
for cmd in uname tar mktemp chmod mkdir cp mv; do
  command -v "$cmd" >/dev/null 2>&1 || die "缺少命令：$cmd"
done
if [ "$service" -eq 1 ] && [ -z "$vkey" ]; then
  for cmd in od tr cat sed; do
    command -v "$cmd" >/dev/null 2>&1 || die "缺少命令：$cmd"
  done
fi
if command -v curl >/dev/null 2>&1; then fetch=curl
elif command -v wget >/dev/null 2>&1; then fetch=wget
elif command -v uclient-fetch >/dev/null 2>&1; then fetch=uclient-fetch
else die '需要 curl、wget 或 uclient-fetch'; fi
if command -v sha256sum >/dev/null 2>&1; then checksum=sha256sum
elif command -v shasum >/dev/null 2>&1; then checksum=shasum
else die '需要 sha256sum 或 shasum 校验下载文件'; fi

case "$(uname -s)" in
  Linux) os=linux ;; Darwin) os=darwin ;; FreeBSD) os=freebsd ;;
  *) die '当前系统不支持此脚本' ;;
esac
if [ -z "$arch" ]; then
  case "$(uname -m)" in
    x86_64|amd64) arch=amd64 ;; i?86) arch=386 ;;
    aarch64|arm64) arch=arm64 ;;
    armv7*) arch=arm_v7 ;; armv6*) arch=arm_v6 ;; armv5*) arch=arm_v5 ;;
    arm) arch=arm ;; mips|mipsle) arch=$(uname -m)_softfloat ;;
    mips64|mips64le) arch=$(uname -m) ;;
    loongarch64|loong64) arch=loong64 ;; riscv64) arch=riscv64 ;;
    *) die '无法识别架构，请用 --arch 指定' ;;
  esac
fi
case "$arch" in
  amd64|386|arm64|arm|arm_v5|arm_v6|arm_v7|mips|mipsle|mips64|mips64le|mips_softfloat|mipsle_softfloat|mips64_softfloat|mips64le_softfloat|loong64|riscv64) ;;
  *) die "不支持的架构：$arch" ;;
esac
archive=${os}_${arch}_client.tar.gz
printf '检测到 %s/%s，使用自编译包 %s\n' "$os" "$arch" "$archive"
work=$(mktemp -d)
stage=
cleanup() { rm -rf "$work"; if [ -n "$stage" ]; then rm -f "$stage"; fi; }
trap cleanup 0
trap 'exit 130' INT
trap 'exit 143' TERM
download() {
  printf '下载 %s\n' "$1"
  case "$fetch" in
    curl) curl -fsSL --connect-timeout 10 --max-time 300 --retry 2 -o "$2" "$1" ;;
    wget) wget -T 60 -O "$2" "$1" ;;
    uclient-fetch) uclient-fetch -T 60 -O "$2" "$1" ;;
  esac
}
download "${base%/}/$archive" "$work/$archive"
download "${base%/}/$archive.sha256" "$work/checksum"
read -r expected ignored < "$work/checksum" || die '无法读取 SHA256 校验文件'
[ "${#expected}" -eq 64 ] || die 'SHA256 校验文件格式错误'
case "$expected" in *[!0-9a-fA-F]*) die 'SHA256 校验文件格式错误' ;; esac
if [ "$checksum" = sha256sum ]; then
  actual=$(sha256sum "$work/$archive")
else
  actual=$(shasum -a 256 "$work/$archive")
fi
actual=${actual%% *}
[ "$actual" = "$expected" ] || die '安装包 SHA256 校验失败，未修改已安装程序'
# Extract only the expected regular files; never unpack arbitrary archive paths.
mkdir "$work/unpack"
tar -xzf "$work/$archive" -C "$work/unpack" npc conf/npc.conf
# Older client archives also carry this optional account file.
if tar -tzf "$work/$archive" | grep -qx 'conf/multi_account.conf'; then
  tar -xzf "$work/$archive" -C "$work/unpack" conf/multi_account.conf
fi
[ -f "$work/unpack/npc" ] && [ ! -L "$work/unpack/npc" ] || die '安装包缺少有效 npc'
chmod 755 "$work/unpack/npc"
"$work/unpack/npc" -version || die 'npc 无法在本机运行，请检查系统与用户空间架构'
mkdir -p "$bin_dir" "$config_dir"
if [ "$service" -eq 1 ] && [ -z "$vkey" ]; then
  device_file=$config_dir/npc-device.id
  if [ ! -f "$device_file" ]; then
    (umask 077; od -An -N16 -tx1 /dev/urandom | tr -d ' \n' > "$device_file")
  fi
  device_id=$(cat "$device_file")
  [ "${#device_id}" -eq 32 ] || die '设备标识文件格式错误'
  case "$device_id" in *[!0-9a-f]*) die '设备标识文件格式错误' ;; esac
  host_name=$(uname -n)
  # Hostnames contain DNS labels. Keep request form fields separate from script stdin.
  case "$host_name" in *[!a-zA-Z0-9._-]*|'') die 'hostname 格式不支持，请使用有效的主机名' ;; esac
  form="device_id=$device_id&hostname=$host_name"
  printf '通过 NPS 接口创建或复用客户端，备注：%s\n' "$host_name"
  case "$fetch" in
    curl) curl -fsSL --connect-timeout 10 --max-time 90 -H "Authorization: Bearer $enroll_token" --data "$form" -o "$work/enrollment.json" "$enroll_url" ;;
    wget) wget -q -T 90 --header "Authorization: Bearer $enroll_token" --post-data "$form" -O "$work/enrollment.json" "$enroll_url" ;;
    uclient-fetch) uclient-fetch -q -T 90 --header "Authorization: Bearer $enroll_token" --post-data "$form" -O "$work/enrollment.json" "$enroll_url" ;;
  esac
  vkey=$(sed -n 's/.*"vkey":[[:space:]]*"\([0-9a-f]*\)".*/\1/p' "$work/enrollment.json")
  assigned_server=$(sed -n 's/.*"server":[[:space:]]*"\([^"]*\)".*/\1/p' "$work/enrollment.json")
  assigned_type=$(sed -n 's/.*"type":[[:space:]]*"\([a-z]*\)".*/\1/p' "$work/enrollment.json")
  client_id=$(sed -n 's/.*"client_id":[[:space:]]*\([0-9][0-9]*\).*/\1/p' "$work/enrollment.json")
  ssh_port=$(sed -n 's/.*"ssh_port":[[:space:]]*\([0-9][0-9]*\).*/\1/p' "$work/enrollment.json")
  ssh_host=$(sed -n 's/.*"ssh_host":[[:space:]]*"\([^"]*\)".*/\1/p' "$work/enrollment.json")
  [ "${#vkey}" -eq 32 ] && [ -n "$client_id" ] || die 'NPS 接口未返回有效客户端信息'
  case "$ssh_port" in 19[0-9][0-9][0-9]) ;; *) die 'NPS 接口未返回有效 SSH 隧道端口' ;; esac
  [ -n "$ssh_host" ] || die 'NPS 接口未返回有效 SSH 隧道地址'
  server=${server:-$assigned_server}
  transport=${transport:-$assigned_type}
  case "$server" in *:*) ;; *) die 'NPS 接口未返回有效连接地址' ;; esac
  case "$transport" in tcp|tls|kcp|quic|ws|wss) ;; *) die 'NPS 接口未返回有效连接类型' ;; esac
  printf 'NPS 客户端已就绪，ID：%s，备注：%s\n' "$client_id" "$host_name"
fi
for name in npc.conf multi_account.conf; do
  src=$work/unpack/conf/$name
  if [ "$name" = multi_account.conf ] && [ ! -e "$src" ]; then continue; fi
  [ -f "$src" ] && [ ! -L "$src" ] || die "安装包缺少有效 $name"
  if [ ! -e "$config_dir/$name" ]; then
    (umask 077; cp "$src" "$config_dir/$name")
  fi
done
# Rename within the destination filesystem; works when the old npc is running.
stage=$(mktemp "$bin_dir/.npc.XXXXXX")
cp "$work/unpack/npc" "$stage"
chmod 755 "$stage"
mv -f "$stage" "$bin_dir/npc"
stage=
printf 'npc 已安装：%s/npc\n' "$bin_dir"
if [ "$service" -eq 1 ]; then
  "$bin_dir/npc" install "-server=$server" "-vkey=$vkey" "-type=${transport:-tcp}"
  "$bin_dir/npc" start
  printf '已请求启动 npc 服务，请在 NPS 管理页面确认客户端在线。\n'
  if [ -n "$ssh_port" ]; then
    printf 'TCP 隧道：%s:%s → 本机 127.0.0.1:22\n' "$ssh_host" "$ssh_port"
    printf 'SSH 连接：ssh -p %s 用户名@%s\n' "$ssh_port" "$ssh_host"
  fi
else
  printf '配置目录：%s（已有配置保留）\n' "$config_dir"
fi
