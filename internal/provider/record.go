package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

type entry struct {
	Pool      string    `json:"pool"`
	Requested time.Time `json:"requested"`
	ID        int       `json:"id,omitempty"`
	Deleted   time.Time `json:"deleted,omitzero"`
}

type ledger map[string]entry

type record struct {
	client    kubernetes.Interface
	namespace string
	name      string
}

func (r record) get(ctx context.Context) (*corev1.ConfigMap, ledger, error) {
	cm, err := r.client.CoreV1().ConfigMaps(r.namespace).Get(ctx, r.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, ledger{}, nil
	}
	if err != nil {
		return nil, nil, err
	}

	l := ledger{}
	for name, value := range cm.Data {
		var e entry
		if err := json.Unmarshal([]byte(value), &e); err != nil {
			return nil, nil, fmt.Errorf("record entry %s: %w", name, err)
		}
		l[name] = e
	}

	return cm, l, nil
}

func (r record) update(ctx context.Context, change func(ledger) error) error {
	cm, l, err := r.get(ctx)
	if err != nil {
		return err
	}
	if err := change(l); err != nil {
		return err
	}

	data := map[string]string{}
	for name, e := range l {
		value, err := json.Marshal(e)
		if err != nil {
			return err
		}
		data[name] = string(value)
	}

	configMaps := r.client.CoreV1().ConfigMaps(r.namespace)
	if cm == nil {
		_, err = configMaps.Create(ctx, &corev1.ConfigMap{Name: r.name, Namespace: r.namespace, Data: data}, metav1.CreateOptions{})
	} else {
		cm.Data = data
		_, err = configMaps.Update(ctx, cm, metav1.UpdateOptions{})
	}

	return err
}
