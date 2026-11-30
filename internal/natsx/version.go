package natsx

// ServerVersion returns the connected NATS server's version as advertised in
// its INFO protocol message, or the empty string while no server is connected.
// The host role checks the process runtime's 2.10 floor against this value
// before it creates any process consumer (EFR-2).
func (c *Conn) ServerVersion() string {
	if c.stopping.Load() || !c.nc.IsConnected() {
		return ""
	}
	return c.nc.ConnectedServerVersion()
}
