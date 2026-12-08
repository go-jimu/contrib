package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/go-jimu/components/config"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// Option configures NewSource.
type Option func(*options)

type options struct {
	Namespace     string
	LabelSelector string
	FieldSelector string
	KubeConfig    string
	Master        string
}

// WithNamespace sets the namespace of the ConfigMaps to load; it is required.
func WithNamespace(ns string) Option {
	return func(o *options) {
		o.Namespace = ns
	}
}

// WithLabelSelector selects ConfigMaps by label, such as app=test.
func WithLabelSelector(label string) Option {
	return func(o *options) {
		o.LabelSelector = label
	}
}

// WithFieldSelector selects ConfigMaps by field, such as metadata.name=app.
func WithFieldSelector(field string) Option {
	return func(o *options) {
		o.FieldSelector = field
	}
}

// WithKubeConfig sets the kubeconfig file, for running outside the cluster.
// Without it the source uses the in-cluster config.
func WithKubeConfig(config string) Option {
	return func(o *options) {
		o.KubeConfig = config
	}
}

// WithMaster sets the API server URL, used with WithKubeConfig.
func WithMaster(master string) Option {
	return func(o *options) {
		o.Master = master
	}
}

type kube struct {
	opts   options
	client kubernetes.Interface
}

// NewSource returns the config.Source of the selected ConfigMaps: each data
// entry becomes a key namespace/name/entry.
func NewSource(opts ...Option) config.Source {
	op := options{}
	for _, o := range opts {
		o(&op)
	}
	return &kube{
		opts: op,
	}
}

func (k *kube) init() (err error) {
	var config *rest.Config
	if k.opts.KubeConfig != "" {
		if config, err = clientcmd.BuildConfigFromFlags(k.opts.Master, k.opts.KubeConfig); err != nil {
			return err
		}
	} else {
		if config, err = rest.InClusterConfig(); err != nil {
			return err
		}
	}
	if k.client, err = kubernetes.NewForConfig(config); err != nil {
		return err
	}
	return nil
}

func (k *kube) load() (kvs []*config.KeyValue, err error) {
	cmList, err := k.client.
		CoreV1().
		ConfigMaps(k.opts.Namespace).
		List(context.Background(), metav1.ListOptions{
			LabelSelector: k.opts.LabelSelector,
			FieldSelector: k.opts.FieldSelector,
		})
	if err != nil {
		return nil, err
	}
	for _, cm := range cmList.Items {
		kvs = append(kvs, k.configMap(cm)...)
	}
	return kvs, nil
}

func (k *kube) configMap(cm v1.ConfigMap) (kvs []*config.KeyValue) {
	for name, val := range cm.Data {
		k := fmt.Sprintf("%s/%s/%s", k.opts.Namespace, cm.Name, name)

		kvs = append(kvs, &config.KeyValue{
			Key:    k,
			Value:  []byte(val),
			Format: strings.TrimPrefix(filepath.Ext(k), "."),
		})
	}
	return kvs
}

func (k *kube) Load() ([]*config.KeyValue, error) {
	if k.opts.Namespace == "" {
		return nil, errors.New("options namespace not full")
	}
	// The client is created once: the watcher keeps using it while a later
	// Load, such as a config retry, runs.
	if k.client == nil {
		if err := k.init(); err != nil {
			return nil, err
		}
	}
	return k.load()
}

func (k *kube) Watch() (config.Watcher, error) {
	return newWatcher(k)
}
