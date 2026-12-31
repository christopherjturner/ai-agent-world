export function createStore() {
  const state = {
    world: null,
    events: [],
    sseConnected: false,
  };
  const listeners = new Set();
  const emit = () => {
    for (const fn of listeners) fn(state);
  };
  return {
    get: () => state,
    subscribe: (fn) => {
      listeners.add(fn);
      return () => listeners.delete(fn);
    },
    setWorld: (w) => {
      state.world = w;
      emit();
    },
    setEvents: (evs) => {
      state.events = Array.isArray(evs) ? evs.slice(-500) : [];
      emit();
    },
    pushEvent: (ev) => {
      state.events.push(ev);
      if (state.events.length > 500) state.events.shift();
      emit();
    },
    setSSE: (ok) => {
      state.sseConnected = ok;
      emit();
    },
  };
}
