package apollo

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/apolloconfig/agollo/v5"
	"github.com/apolloconfig/agollo/v5/agcache"
	"github.com/apolloconfig/agollo/v5/constant"
	apolloconfig "github.com/apolloconfig/agollo/v5/env/config"
	"github.com/apolloconfig/agollo/v5/extension"
	"github.com/go-jimu/components/config"
	"github.com/go-jimu/components/encoding"
	"github.com/go-jimu/components/logging"
)

type apollo struct {
	client agollo.Client
	opt    *options
}

const (
	yaml       = "yaml"
	yml        = "yml"
	json       = "json"
	properties = "properties"
)

var formats map[string]struct{}

// Option configures NewSource.
type Option func(*options)

type options struct {
	appid          string
	secret         string
	cluster        string
	endpoint       string
	namespace      string
	isBackupConfig bool
	backupPath     string
	originConfig   bool
}

// WithAppID sets the Apollo app ID.
func WithAppID(appID string) Option {
	return func(o *options) {
		o.appid = appID
	}
}

// WithCluster sets the Apollo cluster.
func WithCluster(cluster string) Option {
	return func(o *options) {
		o.cluster = cluster
	}
}

// WithEndpoint sets the address of the Apollo config server.
func WithEndpoint(endpoint string) Option {
	return func(o *options) {
		o.endpoint = endpoint
	}
}

// WithEnableBackup makes agollo write the config it fetches to a local
// backup file.
func WithEnableBackup() Option {
	return func(o *options) {
		o.isBackupConfig = true
	}
}

// WithDisableBackup turns the local backup off.
func WithDisableBackup() Option {
	return func(o *options) {
		o.isBackupConfig = false
	}
}

// WithSecret sets the Apollo app secret.
func WithSecret(secret string) Option {
	return func(o *options) {
		o.secret = secret
	}
}

// WithNamespace sets the namespaces to load, comma-separated.
func WithNamespace(name string) Option {
	return func(o *options) {
		o.namespace = name
	}
}

// WithBackupPath sets the directory of the local backup.
func WithBackupPath(backupPath string) Option {
	return func(o *options) {
		o.backupPath = backupPath
	}
}

// WithOriginalConfig loads JSON and YAML namespaces as their original text
// instead of parsing them into keys. It registers its parsers with agollo for
// the whole process.
func WithOriginalConfig() Option {
	return func(o *options) {
		extension.AddFormatParser(constant.JSON, &jsonExtParser{})
		extension.AddFormatParser(constant.YAML, &yamlExtParser{})
		extension.AddFormatParser(constant.YML, &yamlExtParser{})
		o.originConfig = true
	}
}

// NewSource returns the config.Source of the Apollo namespaces WithNamespace
// names.
func NewSource(opts ...Option) config.Source {
	op := options{}
	for _, o := range opts {
		o(&op)
	}
	client, err := agollo.StartWithConfig(func() (*apolloconfig.AppConfig, error) {
		return &apolloconfig.AppConfig{
			AppID:            op.appid,
			Cluster:          op.cluster,
			NamespaceName:    op.namespace,
			IP:               op.endpoint,
			IsBackupConfig:   op.isBackupConfig,
			Secret:           op.secret,
			BackupConfigPath: op.backupPath,
		}, nil
	})
	if err != nil {
		panic(err)
	}
	return &apollo{client: client, opt: &op}
}

// marshal encodes namespace values with the codec registered for format.
func marshal(format string, v interface{}) ([]byte, error) {
	codec := encoding.GetCodec(format)
	if codec == nil {
		return nil, fmt.Errorf("apollo: no codec registered for format %q", format)
	}
	return codec.Marshal(v)
}

func format(ns string) string {
	arr := strings.Split(ns, ".")
	suffix := arr[len(arr)-1]
	if len(arr) <= 1 || suffix == properties {
		return json
	}
	if _, ok := formats[suffix]; !ok {
		return json
	}

	return suffix
}

func (e *apollo) load() []*config.KeyValue {
	kvs := make([]*config.KeyValue, 0)
	namespaces := strings.Split(e.opt.namespace, ",")

	for _, ns := range namespaces {
		if !e.opt.originConfig {
			kv, err := e.getConfig(ns)
			if err != nil {
				slog.Error("apollo get config failed", logging.Error(err))
				continue
			}
			kvs = append(kvs, kv)
			continue
		}
		if strings.Contains(ns, ".") && !strings.HasSuffix(ns, "."+properties) &&
			(format(ns) == yaml || format(ns) == yml || format(ns) == json) {
			kv, err := e.getOriginConfig(ns)
			if err != nil {
				slog.Error("apollo get config failed", logging.Error(err))
				continue
			}
			kvs = append(kvs, kv)
			continue
		}
		kv, err := e.getConfig(ns)
		if err != nil {
			slog.Error("apollo get config failed", logging.Error(err))
			continue
		}
		kvs = append(kvs, kv)
	}
	return kvs
}

func (e *apollo) getConfig(ns string) (*config.KeyValue, error) {
	return namespaceKeyValue(ns, e.client.GetConfigCache(ns))
}

// namespaceKeyValue encodes every key of a properties-style namespace from its
// cache. A change to the namespace replaces the whole value in config, so the
// value always carries the full namespace.
func namespaceKeyValue(ns string, cache agcache.CacheInterface) (*config.KeyValue, error) {
	next := map[string]interface{}{}
	if cache != nil {
		cache.Range(func(key, value interface{}) bool {
			k, ok := key.(string)
			if !ok {
				return true
			}
			resolve(genKey(ns, k), value, next)
			return true
		})
	}
	f := format(ns)
	val, err := marshal(f, next)
	if err != nil {
		return nil, err
	}
	return &config.KeyValue{
		Key:    ns,
		Value:  val,
		Format: f,
	}, nil
}

func (e apollo) getOriginConfig(ns string) (*config.KeyValue, error) {
	cache := e.client.GetConfigCache(ns)
	if cache == nil {
		return nil, fmt.Errorf("apollo: nil config cache for namespace %q", ns)
	}
	value, err := cache.Get("content")
	if err != nil {
		return nil, err
	}
	str, ok := value.(string)
	if !ok {
		return nil, fmt.Errorf("apollo: unexpected content type %T for namespace %q", value, ns)
	}
	return &config.KeyValue{
		Key:    ns,
		Value:  []byte(str),
		Format: format(ns),
	}, nil
}

func (e *apollo) Load() (kv []*config.KeyValue, err error) {
	return e.load(), nil
}

func (e *apollo) Watch() (config.Watcher, error) {
	w, err := newWatcher(e)
	if err != nil {
		return nil, err
	}
	return w, nil
}

// resolve stores value in target under key, split on dots into nested maps:
// app.name = "application" becomes target[app][name] = "application". A key
// that collides with a non-map value is logged and dropped.
func resolve(key string, value interface{}, target map[string]interface{}) {
	keys := strings.Split(key, ".")
	last := len(keys) - 1
	cursor := target

	for i, k := range keys {
		if i == last {
			cursor[k] = value
			break
		}

		v, ok := cursor[k]
		if !ok {
			deeper := make(map[string]interface{})
			cursor[k] = deeper
			cursor = deeper
			continue
		}

		if cursor, ok = v.(map[string]interface{}); !ok {
			slog.Warn("duplicate key", slog.String("key", strings.Join(keys[:i+1], ".")))
			break
		}
	}
}

// genKey returns the config key of sub in namespace ns: namespace.ext and
// sub give namespace.sub.
func genKey(ns, sub string) string {
	arr := strings.Split(ns, ".")
	if len(arr) == 1 {
		if ns == "" {
			return sub
		}

		return ns + "." + sub
	}

	suffix := arr[len(arr)-1]
	_, ok := formats[suffix]
	if ok {
		return strings.Join(arr[:len(arr)-1], ".") + "." + sub
	}

	return ns + "." + sub
}

func init() {
	formats = make(map[string]struct{})

	formats[yaml] = struct{}{}
	formats[yml] = struct{}{}
	formats[json] = struct{}{}
	formats[properties] = struct{}{}
}
