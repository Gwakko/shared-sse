// Script of the SharedWorker (built to dist/worker.global.js). Self-starting.
import { createWorkerHost } from './host';

const host = createWorkerHost();
(self as unknown as { onconnect: (e: { ports: Parameters<typeof host.connect>[0][] }) => void }).onconnect = (e) => {
  const port = e.ports[0];
  if (port) host.connect(port);
};
