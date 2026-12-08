package etcd

import (
	"context"
	"errors"
	"path/filepath"
	"strings"

	"github.com/go-jimu/components/config"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Option configures New.
type Option func(o *options)

type options struct {
	ctx    context.Context
	path   string
	prefix bool
}

// WithContext sets the context Load and the watch run on,
// context.Background() by default.
func WithContext(ctx context.Context) Option {
	return func(o *options) {
		o.ctx = ctx
	}
}

// WithPath sets the key to load.
func WithPath(p string) Option {
	return func(o *options) {
		o.path = p
	}
}

// WithPrefix loads every key under the path when prefix is true.
func WithPrefix(prefix bool) Option {
	return func(o *options) {
		o.prefix = prefix
	}
}

type source struct {
	client  *clientv3.Client
	options *options
}

// NewSource returns the config.Source of the key WithPath names, or of every
// key under it with WithPrefix; a value's format is its key's extension. It
// returns an error when no path is set.
func NewSource(client *clientv3.Client, opts ...Option) (config.Source, error) {
	options := &options{
		ctx:    context.Background(),
		path:   "",
		prefix: false,
	}

	for _, opt := range opts {
		opt(options)
	}

	if options.path == "" {
		return nil, errors.New("path invalid")
	}

	return &source{
		client:  client,
		options: options,
	}, nil
}

func (s *source) Load() ([]*config.KeyValue, error) {
	var opts []clientv3.OpOption
	if s.options.prefix {
		opts = append(opts, clientv3.WithPrefix())
	}

	rsp, err := s.client.Get(s.options.ctx, s.options.path, opts...)
	if err != nil {
		return nil, err
	}
	kvs := make([]*config.KeyValue, 0, len(rsp.Kvs))
	for _, item := range rsp.Kvs {
		k := string(item.Key)
		kvs = append(kvs, &config.KeyValue{
			Key:    k,
			Value:  item.Value,
			Format: strings.TrimPrefix(filepath.Ext(k), "."),
		})
	}
	return kvs, nil
}

func (s *source) Watch() (config.Watcher, error) {
	return newWatcher(s), nil
}
