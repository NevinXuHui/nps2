package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
)

// Settings is local bootstrap configuration, never returned directly by an API.
type Settings struct {
	Driver string `json:"driver"`
	DSN    string `json:"dsn"`
	Source string `json:"-"`
}

type ConnectionView struct {
	Driver      string `json:"driver"`
	Host        string `json:"host"`
	Port        int    `json:"port"`
	Database    string `json:"database"`
	Username    string `json:"username"`
	TLS         string `json:"tls"`
	PasswordSet bool   `json:"password_set"`
	Source      string `json:"source"`
	Editable    bool   `json:"editable"`
}

type ConnectionInput struct {
	Driver, Host, Database, Username, Password, TLS string
	Port                                            int
	ClearPassword                                   bool
}

var activeSettings atomic.Pointer[Settings]
var settingsMu sync.Mutex

// SetActive is called once after successful persistence initialization.
func SetActive(s Settings) { copy := s; activeSettings.Store(&copy) }
func Active() (Settings, bool) {
	p := activeSettings.Load()
	if p == nil {
		return Settings{}, false
	}
	return *p, true
}

// Resolve prioritizes an explicitly saved Web configuration. Without one,
// existing environment/config-file deployments keep their original behavior.
func Resolve(root string, defaults Settings, envName string) (Settings, error) {
	defaults.Driver = strings.ToLower(strings.TrimSpace(defaults.Driver))
	if defaults.Driver == "" {
		defaults.Driver = "file"
	}
	defaults.Source = "config"
	if dsn := os.Getenv(envName); dsn != "" {
		defaults.DSN = dsn
		defaults.Source = "environment"
	}
	b, err := os.ReadFile(filepath.Join(root, "conf", "storage.json"))
	if os.IsNotExist(err) {
		return defaults, nil
	}
	if err != nil {
		return Settings{}, errors.New("cannot read saved database configuration")
	}
	var saved Settings
	if json.Unmarshal(b, &saved) != nil {
		return Settings{}, errors.New("invalid saved database configuration")
	}
	if err = validateSettings(saved); err != nil {
		return Settings{}, err
	}
	saved.Source = "web"
	return saved, nil
}

func validateSettings(s Settings) error {
	if s.Driver != "file" && s.Driver != "mysql" {
		return errors.New("存储类型必须为 file 或 mysql")
	}
	if s.Driver == "mysql" {
		c, err := mysql.ParseDSN(s.DSN)
		if err != nil || c.DBName == "" {
			return errors.New("MySQL 连接配置无效或缺少数据库名")
		}
	}
	return nil
}

func Describe(s Settings) (ConnectionView, error) {
	v := ConnectionView{Driver: s.Driver, Host: "127.0.0.1", Port: 3306, TLS: "false", Source: s.Source, Editable: true}
	if s.DSN == "" {
		return v, nil
	}
	c, err := mysql.ParseDSN(s.DSN)
	if err != nil {
		return v, errors.New("当前数据库连接配置无法解析")
	}
	v.Username = c.User
	v.Database = c.DBName
	v.PasswordSet = c.Passwd != ""
	if c.TLSConfig != "" {
		v.TLS = c.TLSConfig
	}
	if c.Net != "tcp" && c.Net != "" {
		v.Host = c.Addr
		v.Port = 0
		v.Editable = false
		return v, nil
	}
	host, port, err := net.SplitHostPort(c.Addr)
	if err != nil {
		v.Editable = false
		return v, nil
	}
	v.Host = host
	v.Port, _ = strconv.Atoi(port)
	if v.TLS != "false" && v.TLS != "true" {
		v.Editable = false
	}
	return v, nil
}

// Build retains non-form DSN parameters and an unchanged password. Unix sockets
// and custom TLS profiles must continue to be configured outside this form.
func Build(base Settings, in ConnectionInput) (Settings, error) {
	in.Driver = strings.ToLower(strings.TrimSpace(in.Driver))
	if in.Driver != "file" && in.Driver != "mysql" {
		return Settings{}, errors.New("存储类型必须为 file 或 mysql")
	}
	out := Settings{Driver: in.Driver, DSN: base.DSN, Source: "web"}
	if in.Driver == "file" {
		return out, nil
	}
	c := mysql.NewConfig()
	if base.DSN != "" {
		var err error
		c, err = mysql.ParseDSN(base.DSN)
		if err != nil {
			return Settings{}, errors.New("当前数据库连接配置无法解析")
		}
		view, err := Describe(base)
		if err != nil || !view.Editable {
			return Settings{}, errors.New("当前连接使用自定义套接字或 TLS 配置，请通过服务端配置修改")
		}
	}
	host := strings.TrimSpace(in.Host)
	if host == "" || strings.ContainsAny(host, "\x00\r\n/() ") || in.Port < 1 || in.Port > 65535 {
		return Settings{}, errors.New("请填写有效的数据库地址和端口")
	}
	db, user := strings.TrimSpace(in.Database), strings.TrimSpace(in.Username)
	if db == "" || user == "" || len(db) > 64 || strings.ContainsAny(db+user, "\x00\r\n") {
		return Settings{}, errors.New("请填写有效的数据库名和用户名")
	}
	if in.TLS != "false" && in.TLS != "true" {
		return Settings{}, errors.New("TLS 选项无效")
	}
	c.Net = "tcp"
	c.Addr = net.JoinHostPort(host, strconv.Itoa(in.Port))
	c.User = user
	c.DBName = db
	c.TLSConfig = in.TLS
	if in.ClearPassword {
		c.Passwd = ""
	} else if in.Password != "" {
		c.Passwd = in.Password
	}
	if c.Params == nil {
		c.Params = map[string]string{}
	}
	if _, ok := c.Params["charset"]; !ok {
		c.Params["charset"] = "utf8mb4"
	}
	out.DSN = c.FormatDSN()
	return out, validateSettings(out)
}

// TestConnection never creates schemas, recovers sessions or imports data.
func TestConnection(ctx context.Context, s Settings) error {
	if err := validateSettings(s); err != nil {
		return err
	}
	if s.Driver != "mysql" {
		return nil
	}
	c, err := mysql.ParseDSN(s.DSN)
	if err != nil {
		return errors.New("数据库配置无效")
	}
	c.Timeout = 5 * time.Second
	c.ReadTimeout = 5 * time.Second
	c.WriteTimeout = 5 * time.Second
	db, err := sql.Open("mysql", c.FormatDSN())
	if err != nil {
		return errors.New("无法初始化 MySQL 连接")
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err = db.PingContext(ctx); err != nil {
		return errors.New("连接失败，请检查地址、端口、账号、密码、TLS 和数据库授权")
	}
	return nil
}

// Configure serializes password-preserving edits, validates connectivity before
// persisting and leaves the running pool untouched. A failed save is atomic.
func Configure(ctx context.Context, root string, defaults Settings, envName string, in ConnectionInput, save bool) (Settings, error) {
	settingsMu.Lock()
	defer settingsMu.Unlock()
	base, err := Resolve(root, defaults, envName)
	if err != nil {
		return Settings{}, err
	}
	next, err := Build(base, in)
	if err != nil {
		return Settings{}, err
	}
	if err = TestConnection(ctx, next); err != nil {
		return Settings{}, err
	}
	if save {
		err = writeSettings(root, next)
	}
	return next, err
}

func writeSettings(root string, s Settings) error {
	if err := validateSettings(s); err != nil {
		return err
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return errors.New("无法编码数据库配置")
	}
	dir := filepath.Join(root, "conf")
	f, err := os.CreateTemp(dir, ".storage-*")
	if err != nil {
		return errors.New("无法保存配置，请检查配置目录写权限")
	}
	path := f.Name()
	defer os.Remove(path)
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(append(data, '\n'))
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(path, filepath.Join(dir, "storage.json"))
	}
	if err != nil {
		return errors.New("保存数据库配置失败，原配置未替换")
	}
	return nil
}

// Equivalent ignores source labels and normalizes driver-specific DSN defaults.
func Equivalent(a, b Settings) bool {
	if a.Driver != b.Driver {
		return false
	}
	if a.Driver == "file" {
		return true
	}
	x, e1 := mysql.ParseDSN(a.DSN)
	y, e2 := mysql.ParseDSN(b.DSN)
	if e1 != nil || e2 != nil {
		return false
	}
	if x.TLSConfig == "false" {
		x.TLSConfig = ""
	}
	if y.TLSConfig == "false" {
		y.TLSConfig = ""
	}
	return x.FormatDSN() == y.FormatDSN()
}
