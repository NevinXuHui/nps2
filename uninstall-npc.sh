#!/bin/sh
# Remove installed host NPC clients, including custom systemd services.
set -eu

die() { printf '错误：%s\n' "$*" >&2; exit 1; }
usage() {
  cat <<'EOF'
用法：sh uninstall-npc.sh [选项]
  --all              全部卸载：服务、进程、已发现程序、NPC 配置及专用目录
  --bin-dir DIR      限定程序目录（不处理其他目录的客户端）
  --config-dir DIR   配置目录，默认 /etc/nps/conf
  --purge-config     删除发现的 npc.conf 和 npc.conf.default
  --no-service       跳过系统服务管理，仍会停止所选程序的进程
  --dry-run          只预览，不停止进程、不删除文件
  -h, --help         显示帮助
自动检查大小写服务名、自定义 systemd 服务、运行进程及常见安装目录。
默认保留配置；--all 同时清理 /opt/npc、/usr/local/npc、/etc/npc。
始终保留 NPS 服务端及 /etc/nps 中共享的 multi_account.conf。
EOF
}
bin_dir=
config_dir=/etc/nps/conf
purge=0
all=0
manage_service=1
dry_run=0
while [ "$#" -gt 0 ]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --all) all=1; purge=1; shift ;;
    --purge-config) purge=1; shift ;;
    --no-service) manage_service=0; shift ;;
    --dry-run) dry_run=1; shift ;;
    --bin-dir|--config-dir)
      [ "$#" -ge 2 ] && [ -n "$2" ] || die "$1 需要参数"
      case "$2" in /*) ;; *) die "$1 必须是绝对路径" ;; esac
      case "$1" in --bin-dir) bin_dir=${2%/}; [ -n "$bin_dir" ] || bin_dir=/ ;; --config-dir) config_dir=$2 ;; esac
      shift 2 ;;
    *) die "未知选项：$1" ;;
  esac
done
os=$(uname -s)
case "$os" in Linux|Darwin|FreeBSD) ;; *) die '当前系统不支持此脚本' ;; esac
if [ "$manage_service" -eq 1 ] && [ "$dry_run" -eq 0 ]; then
  [ "$(id -u)" -eq 0 ] || die '卸载系统服务需要 root 权限'
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' 0
trap 'exit 130' INT
trap 'exit 143' TERM
touch "$work/binaries" "$work/units" "$work/configs"
run() {
  if [ "$dry_run" -eq 1 ]; then
    printf '[预览]'; printf ' <%s>' "$@"; printf '\n'
  else
    "$@"
  fi
}
in_scope() { [ -z "$bin_dir" ] || [ "$(dirname "$1")" = "$bin_dir" ]; }
add_binary() {
  case "$1" in /*/npc) ;; *) return 0 ;; esac
  if in_scope "$1"; then printf '%s\n' "$1" >> "$work/binaries"; fi
}
process_exe() {
  link=$(readlink "$1/exe" 2>/dev/null) || return 0
  printf '%s\n' "${link% (deleted)}"
}
list_processes() {
  # Scan symlinks in one process instead of spawning a shell for every system PID.
  find /proc/[0-9]*/exe \( -lname '*/npc' -o -lname '*/npc (deleted)' \) -print 2>/dev/null > "$work/processes" || :
}
if [ -n "$bin_dir" ]; then
  add_binary "$bin_dir/npc"
else
  for dir in /usr/bin /usr/local/bin /opt/npc /usr/local/npc /etc/npc /etc/nps /opt/nps; do add_binary "$dir/npc"; done
  path_binary=$(command -v npc 2>/dev/null || true)
  [ -z "$path_binary" ] || add_binary "$path_binary"
fi
if [ "$os" = Linux ]; then
  command -v readlink >/dev/null 2>&1 || die '需要 readlink 识别运行中的 npc'
  command -v find >/dev/null 2>&1 || die '需要 find 识别运行中的 npc'
  list_processes
  while IFS= read -r proc_link; do
    proc=${proc_link%/exe}
    exe=$(process_exe "$proc")
    case "$exe" in /*/npc) add_binary "$exe" ;; esac
  done < "$work/processes"
fi
systemd=0
if [ "$manage_service" -eq 1 ] && [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
  systemd=1
  systemctl list-unit-files --type=service --no-legend --no-pager > "$work/unit-list" || die '无法枚举系统服务'
  systemctl list-units --all --type=service --plain --no-legend --no-pager >> "$work/unit-list" || die '无法枚举运行中的系统服务'
  { printf '%s\n' Npc.service npc.service; awk '{print $1}' "$work/unit-list"; } | sort -u > "$work/unit-names"
  while IFS= read -r unit; do
    [ -n "$unit" ] || continue
    case "$unit" in *@.service) continue ;; esac
    exec_info=$(systemctl show "$unit" --property=ExecStart --value) || die "无法检查服务：$unit"
    exe=$(printf '%s\n' "$exec_info" | sed -n 's/.*path=\([^;]*\);.*/\1/p' | sed 's/[[:space:]]*$//')
    matches=0
    case "$exe" in /*/npc) if in_scope "$exe"; then matches=1; add_binary "$exe"; fi ;; esac
    if [ -z "$bin_dir" ]; then
      case "$unit" in Npc.service|npc.service) if [ -z "$exe" ]; then matches=1; fi ;; esac
    fi
    [ "$matches" -eq 1 ] || continue
    state=$(systemctl show "$unit" --property=LoadState --value) || die "无法查询服务：$unit"
    [ "$state" != not-found ] && [ -n "$state" ] || continue
    fragment=$(systemctl show "$unit" --property=FragmentPath --value) || die "无法查询服务文件：$unit"
    case "$fragment" in
      /etc/systemd/system/*.service|/usr/lib/systemd/system/*.service|/lib/systemd/system/*.service) ;;
      *) die "服务文件位置无法自动处理：$unit ($fragment)，未执行卸载" ;;
    esac
    printf '%s\n' "$unit" >> "$work/units"
    printf '%s\n' "$fragment" > "$work/$unit.path"
  done < "$work/unit-names"
fi
sort -u "$work/binaries" > "$work/selected"
printf '%s\n' "$config_dir" > "$work/configs"
if [ -z "$bin_dir" ]; then printf '%s\n' /etc/nps >> "$work/configs"; fi
while IFS= read -r binary; do
  dir=$(dirname "$binary")
  printf '%s\n' "$dir" "$dir/conf" >> "$work/configs"
done < "$work/selected"
sort -u "$work/configs" > "$work/config-dirs"
if [ "$systemd" -eq 1 ]; then
  while IFS= read -r unit; do
    printf '处理服务：%s\n' "$unit"
    run systemctl stop "$unit" || die "停止 $unit 失败，程序尚未删除"
    run systemctl disable "$unit" || die "禁用 $unit 失败，程序尚未删除"
  done < "$work/units"
elif [ "$manage_service" -eq 1 ]; then
  while IFS= read -r binary; do
    if [ -x "$binary" ]; then
      run "$binary" stop || die '停止 NPC 服务失败'
      run "$binary" uninstall || die '卸载 NPC 服务失败'
      break
    fi
  done < "$work/selected"
  if [ "$dry_run" -eq 0 ]; then
    for file in /etc/init.d/Npc /etc/init.d/npc /Library/LaunchDaemons/Npc.plist /usr/local/etc/rc.d/Npc; do
      [ ! -e "$file" ] || die "服务文件仍存在：$file，程序尚未删除"
    done
  fi
fi
# Re-scan after service stop to find independently started copies too.
if [ "$os" = Linux ]; then
  list_processes
  while IFS= read -r proc_link; do
    proc=${proc_link%/exe}
    exe=$(process_exe "$proc")
    [ -n "$exe" ] || continue
    grep -Fxq "$exe" "$work/selected" || continue
    pid=${proc##*/}
    printf '停止进程：%s (%s)\n' "$pid" "$exe"
    run kill -TERM "$pid" || die "无法停止 npc 进程 $pid"
    if [ "$dry_run" -eq 0 ]; then
      attempts=0
      while [ "$(process_exe "$proc")" = "$exe" ] && [ "$attempts" -lt 10 ]; do
        sleep 1
        attempts=$((attempts + 1))
      done
      if [ "$(process_exe "$proc")" = "$exe" ]; then kill -KILL "$pid" || die "无法结束 npc 进程 $pid"; fi
    fi
  done < "$work/processes"
fi
if [ "$systemd" -eq 1 ] && [ -s "$work/units" ]; then
  while IFS= read -r unit; do
    fragment=$(cat "$work/$unit.path")
    run rm -f "$fragment"
    if [ "$all" -eq 1 ]; then run rm -rf "/etc/systemd/system/$unit.d"; fi
  done < "$work/units"
  run systemctl daemon-reload
  if [ "$dry_run" -eq 0 ]; then
    while IFS= read -r unit; do
      state=$(systemctl show "$unit" --property=LoadState --value) || die '无法确认服务卸载结果'
      [ "$state" = not-found ] || die "服务 $unit 仍存在，程序尚未删除"
    done < "$work/units"
  fi
fi
while IFS= read -r binary; do
  for file in "$binary" "$(dirname "$binary")/npc-update"; do
    if [ -e "$file" ] || [ -L "$file" ]; then
      run rm -f "$file"
      printf '处理程序：%s\n' "$file"
    fi
  done
done < "$work/selected"
if [ "$purge" -eq 1 ]; then
  while IFS= read -r dir; do
    for name in npc.conf npc.conf.default npc-device.id; do
      if [ -e "$dir/$name" ] || [ -L "$dir/$name" ]; then run rm -f "$dir/$name"; fi
    done
  done < "$work/config-dirs"
fi
if [ "$all" -eq 1 ] && [ -z "$bin_dir" ]; then
  for dir in /opt/npc /usr/local/npc /etc/npc; do
    if [ -e "$dir" ] || [ -L "$dir" ]; then run rm -rf "$dir"; fi
  done
  for file in /var/log/npc.log /var/log/npc.log.*; do if [ -f "$file" ]; then run rm -f "$file"; fi; done
fi
if [ "$os" = Linux ] && [ "$dry_run" -eq 0 ]; then
  list_processes
  while IFS= read -r proc_link; do
    proc=${proc_link%/exe}
    exe=$(process_exe "$proc")
    [ -n "$exe" ] || continue
    if grep -Fxq "$exe" "$work/selected"; then die "仍发现 npc 进程 ${proc##*/}：$exe"; fi
  done < "$work/processes"
fi
if [ "$purge" -eq 0 ]; then printf 'NPC 配置已保留。\n'; fi
if [ "$dry_run" -eq 1 ]; then printf '预览结束，未执行卸载。\n'; else printf 'npc 卸载完成。\n'; fi
