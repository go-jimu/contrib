package apollo

import (
	"context"
	"log/slog"
	"strings"

	"github.com/apolloconfig/agollo/v5/agcache"
	"github.com/apolloconfig/agollo/v5/storage"
	"github.com/go-jimu/components/config"
	"github.com/go-jimu/components/logging"
)

type watcher struct {
	out <-chan []*config.KeyValue

	ctx      context.Context
	cancelFn func()
}

type customChangeListener struct {
	ctx          context.Context
	in           chan<- []*config.KeyValue
	originConfig bool
	// cacheOf returns the cache of a namespace, which agollo has already
	// updated when it reports a change.
	cacheOf func(namespace string) agcache.CacheInterface
}

func (c *customChangeListener) onChange(namespace string, changes map[string]*storage.ConfigChange) []*config.KeyValue {
	kv := make([]*config.KeyValue, 0, 2)
	if c.originConfig && strings.Contains(namespace, ".") && !strings.HasSuffix(namespace, "."+properties) &&
		(format(namespace) == yaml || format(namespace) == yml || format(namespace) == json) {
		if value, ok := changes["content"]; ok {
			if value == nil {
				return nil
			}
			var raw []byte
			if value.ChangeType != storage.DELETED && value.NewValue != nil {
				str, ok := value.NewValue.(string)
				if !ok {
					slog.Warn("apollo unexpected content type", slog.String("namespace", namespace))
					return nil
				}
				raw = []byte(str)
			}
			kv = append(kv, &config.KeyValue{
				Key:    namespace,
				Value:  raw,
				Format: format(namespace),
			})
			return kv
		}
	}

	// changes holds only the changed keys; rebuild the namespace from its cache
	// so the unchanged keys stay in config.
	var cache agcache.CacheInterface
	if c.cacheOf != nil {
		cache = c.cacheOf(namespace)
	}
	next, err := namespaceKeyValue(namespace, cache)
	if err != nil {
		slog.Warn("apollo could not handle namespace", slog.String("namespace", namespace), logging.Error(err))
		return nil
	}
	return append(kv, next)
}

func (c *customChangeListener) OnChange(changeEvent *storage.ChangeEvent) {
	if changeEvent == nil {
		return
	}
	change := c.onChange(changeEvent.Namespace, changeEvent.Changes)
	if len(change) == 0 {
		return
	}

	if c.ctx == nil {
		c.in <- change
		return
	}
	select {
	case c.in <- change:
	case <-c.ctx.Done():
	}
}

func (c *customChangeListener) OnNewestChange(_ *storage.FullChangeEvent) {}

func newWatcher(a *apollo) (config.Watcher, error) {
	ctx, cancel := context.WithCancel(context.Background())
	changeCh := make(chan []*config.KeyValue)
	originConfig := a.opt != nil && a.opt.originConfig
	listener := &customChangeListener{
		ctx:          ctx,
		in:           changeCh,
		originConfig: originConfig,
		cacheOf:      a.client.GetConfigCache,
	}
	a.client.AddChangeListener(listener)

	return &watcher{
		out: changeCh,

		ctx: ctx,
		cancelFn: func() {
			a.client.RemoveChangeListener(listener)
			cancel()
		},
	}, nil
}

// Next waits for a change and returns the changed namespace; after Stop it
// returns the context error.
func (w *watcher) Next() ([]*config.KeyValue, error) {
	select {
	case kv := <-w.out:
		return kv, nil
	case <-w.ctx.Done():
		return nil, w.ctx.Err()
	}
}

func (w *watcher) Stop() error {
	if w.cancelFn != nil {
		w.cancelFn()
	}
	return nil
}
