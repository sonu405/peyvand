

On peer events, we have a Observer pattern in place that notifies about peerUP and peerDowns and 
runs all the callback registered to the event.

Some terminology:
1. Signal = the event source. It owns a list of listeners.
2. Slot = a listener, any callable matching void(const Args&...).
3. connect = subscribe
4. emit = publish an event to all subscribers