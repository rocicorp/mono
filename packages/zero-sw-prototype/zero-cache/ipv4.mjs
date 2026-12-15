// zero-cache listens on `::`. Where the kernel has no IPv6 that fails, so
// this is preloaded into it to listen on IPv4 instead.
import net from 'node:net';

const {listen} = net.Server.prototype;
net.Server.prototype.listen = function (...args) {
  if (args[0]?.host === '::') {
    args[0] = {...args[0], host: '0.0.0.0'};
  }
  return listen.apply(this, args);
};
