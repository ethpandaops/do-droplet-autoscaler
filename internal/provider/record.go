package provider

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

type record struct {
	client    kubernetes.Interface
	namespace string
	name      string
}

func (r record) load(ctx context.Context) (map[string]string, error) {
	cm, err := r.client.CoreV1().ConfigMaps(r.namespace).Get(ctx, r.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, err
	}

	return cm.Data, nil
}

func (r record) update(ctx context.Context, change func(map[string]string)) error {
	configMaps := r.client.CoreV1().ConfigMaps(r.namespace)
	cm, err := configMaps.Get(ctx, r.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		cm = &corev1.ConfigMap{Name: r.name, Namespace: r.namespace, Data: map[string]string{}}
		change(cm.Data)
		_, err = configMaps.Create(ctx, cm, metav1.CreateOptions{})

		return err
	}
	if err != nil {
		return err
	}

	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	change(cm.Data)
	_, err = configMaps.Update(ctx, cm, metav1.UpdateOptions{})

	return err
}
