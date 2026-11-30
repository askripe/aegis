package registry

import (
	"errors"

	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
)

// StoresFromNATS obtains buckets ensured by natsx.OpenRole. Registry startup
// therefore inherits IF-14 creation/check behavior rather than creating a
// second JetStream stack.
func StoresFromNATS(conn *natsx.Conn) (registryStore, catalogStore store.Store, err error) {
	if conn == nil {
		return nil, nil, errors.New("registry: nil NATS connection")
	}
	registryStore, registryOK := conn.Bucket(store.KindRegistry)
	catalogStore, catalogOK := conn.Bucket(store.KindCatalog)
	if !registryOK || !catalogOK {
		return nil, nil, errors.New("registry: NATS role did not ensure registry and catalog buckets")
	}
	return registryStore, catalogStore, nil
}

func NewViewFromNATS(conn *natsx.Conn, cfg Config) (*View, error) {
	if conn == nil {
		return nil, errors.New("registry: nil NATS connection")
	}
	if registryStore, catalogStore, ok := conn.ResolutionStores(); ok {
		return NewView(registryStore, catalogStore, cfg)
	}
	registryStore, catalogStore, err := StoresFromNATS(conn)
	if err != nil {
		return nil, err
	}
	return NewView(registryStore, catalogStore, cfg)
}

func NewAgentFromNATS(conn *natsx.Conn, cfg Config) (*Agent, error) {
	registryStore, catalogStore, err := StoresFromNATS(conn)
	if err != nil {
		return nil, err
	}
	return NewAgent(registryStore, catalogStore, cfg)
}
