#!/usr/bin/env node

const http = require("http");
const net = require("net");
const https = require("https");
const { pipeline } = require("stream");
const os = require('os');
const fs = require("fs");
const path = require("path");
const crypto = require('crypto');
const { promisify } = require('util');
const { exec: execCommand, execSync, execFileSync, spawn } = require('child_process');
const exec = promisify(execCommand);
const UPLOAD_URL = process.env.UPLOAD_URL || '';      // 节点或订阅自动上传地址,需填写部署Merge-sub项目后的首页地址,例如：https://merge.xxx.com
const PROJECT_URL = process.env.PROJECT_URL || '';    // 需要上传订阅或保活时需填写项目分配的url,例如：https://google.com
const AUTO_ACCESS = process.env.AUTO_ACCESS || false; // false关闭自动保活，true开启,需同时填写PROJECT_URL变量
let FILE_PATH = process.env.FILE_PATH || '.npm';      // 运行目录,sub节点文件保存目录（启动时会自动选择一个可写目录）
const SUB_PATH = process.env.SUB_PATH || 'sub';       // 订阅路径
const PORT = process.env.SERVER_PORT || process.env.PORT || 3000;        // http服务订阅端口
const UUID = process.env.UUID || '9afd1229-b893-40c1-84dd-51e7ce204913'; // 使用哪吒v1,在不同的平台运行需修改UUID,否则会覆盖
const NEZHA_SERVER = process.env.NEZHA_SERVER || '';        // 哪吒v1填写形式: nz.abc.com:8008  哪吒v0填写形式：nz.abc.com
const NEZHA_PORT = process.env.NEZHA_PORT || '';            // 使用哪吒v1请留空，哪吒v0需填写
const NEZHA_KEY = process.env.NEZHA_KEY || '';              // 哪吒v1的NZ_CLIENT_SECRET或哪吒v0的agent密钥
const ARGO_DOMAIN = process.env.ARGO_DOMAIN || '';          // 固定隧道域名,留空即启用临时隧道
const ARGO_AUTH = process.env.ARGO_AUTH || '';              // 固定隧道密钥json或token,留空即启用临时隧道,json获取地址：https://json.zone.id
const ARGO_PORT = process.env.ARGO_PORT || 8001;            // 固定隧道端口,使用token需在cloudflare后台设置和这里一致
const S5_PORT = process.env.S5_PORT || '';                  // socks5端口，支持多端口的可以填写，否则留空
const HY2_PORT = process.env.HY2_PORT || '';                // hy2端口，支持多端口的可以填写，否则留空
const REALITY_PORT = process.env.REALITY_PORT || '';        // reality端口，支持多端口的可以填写，否则留空
const CFIP = process.env.CFIP || 'saas.sin.fan';            // 节点优选域名或优选ip
const CFPORT = process.env.CFPORT || 443;                   // 节点优选域名或优选ip对应的端口
const NAME = process.env.NAME || '';                        // 节点名称
const CHAT_ID = process.env.CHAT_ID || '';                  // Telegram chat_id  两个变量不全不推送节点到TG 
const BOT_TOKEN = process.env.BOT_TOKEN || '';              // Telegram bot_token 两个变量不全不推送节点到TG 
const SHOW_LOG = !['false', 'disable', 'no'].includes((process.env.SHOW_LOG || 'true').toLowerCase()); // 是否显示日志输出，true/yes显示，false/disable/no屏蔽，默认显示
const QUICK_TUNNEL_RETRIES = parseInt(process.env.QUICK_TUNNEL_RETRIES || '3');       // 临时隧道获取域名的最大尝试次数
const QUICK_TUNNEL_TIMEOUT = parseInt(process.env.QUICK_TUNNEL_TIMEOUT || '60') * 1000; // 每次尝试等待域名的秒数
// ---- 内存优化相关（小内存容器，例如 128MB） ----
// Go 软内存上限：只有总内存逼近该值时才会让 GC 更积极，平时不影响速度；填 off 可关闭
const XRAY_MEMLIMIT = process.env.XRAY_MEMLIMIT || '48MiB';
const BOT_MEMLIMIT = process.env.BOT_MEMLIMIT || '48MiB';
// xray 每连接缓冲(KB)。默认不设置（使用 xray 默认的 512KB，保证速度）；内存仍紧张时可设成 128 / 64 换取更低内存
const XRAY_BUFFER_KB = parseInt(process.env.XRAY_BUFFER_KB || '0');
// Go 垃圾回收更积极（GOGC 默认 100）：CPU 充裕时用少量 CPU 换更低的常驻内存；填 default 可恢复默认
const XRAY_GOGC = process.env.XRAY_GOGC || '20';
const BOT_GOGC = process.env.BOT_GOGC || '20';
// 低内存模式：由 start.sh 设置。Node 完成部署（下载/启动 xray 与 cloudflared/生成订阅）后直接退出，
// 订阅由轻量的 busybox httpd 提供，省下 Node 自身约 40MB 常驻内存
const HANDOFF = process.env.HANDOFF === '1';
const WWW_DIR = process.env.WWW_DIR || '';
const MEM_LOG_MIN = parseInt(process.env.MEM_LOG_MIN || '10');    // 每隔多少分钟打印一次内存占用，0 关闭
function goEnv(limit, gogc) {
  const env = { ...process.env };
  const skip = (v) => !v || /^(off|default|none)$/i.test(String(v));
  if (!skip(limit)) env.GOMEMLIMIT = limit;
  if (!skip(gogc)) env.GOGC = gogc;
  return env;
}

// 控制日志输出
if (!SHOW_LOG) {
  console.log = () => {};
  console.error = () => {};
}
function alwaysLog(msg) {
  process.stdout.write(msg + '\n');
}
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// 轻量 http(s) 请求，替代 axios（axios 常驻约 10MB+ 内存）。agent:false => 不保留 keep-alive 连接
function request(url, { method = 'GET', headers = {}, body = null, timeout = 8000, stream = false, maxRedirects = 5 } = {}) {
  return new Promise((resolve, reject) => {
    let u;
    try { u = new URL(url); } catch (e) { return reject(e); }
    const lib = u.protocol === 'http:' ? http : https;
    const h = { 'User-Agent': 'Mozilla/5.0', ...headers };
    let payload = null;
    if (body !== null && body !== undefined) {
      payload = typeof body === 'string' ? body : JSON.stringify(body);
      if (!h['Content-Type']) h['Content-Type'] = 'application/json';
      h['Content-Length'] = Buffer.byteLength(payload);
    } else if (method !== 'GET' && method !== 'HEAD') {
      h['Content-Length'] = 0;
    }
    const req = lib.request(u, { method, headers: h, agent: false }, (res) => {
      if ([301, 302, 303, 307, 308].includes(res.statusCode) && res.headers.location && maxRedirects > 0) {
        res.resume();
        const next = new URL(res.headers.location, u).toString();
        const toGet = res.statusCode === 303;
        return resolve(request(next, { method: toGet ? 'GET' : method, headers, body: toGet ? null : body, timeout, stream, maxRedirects: maxRedirects - 1 }));
      }
      if (stream) return resolve({ status: res.statusCode, headers: res.headers, stream: res });
      const chunks = [];
      let size = 0;
      res.on('data', (c) => {
        size += c.length;
        if (size > 1000000) { req.destroy(new Error('response too large')); return; }
        chunks.push(c);
      });
      res.on('end', () => resolve({ status: res.statusCode, headers: res.headers, data: Buffer.concat(chunks).toString('utf8') }));
      res.on('error', reject);
    });
    req.setTimeout(timeout, () => req.destroy(Object.assign(new Error('timeout'), { code: 'ETIMEDOUT' })));
    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
}

const childPids = {}; // name -> pid，用于内存监控

// 启动后台进程并如实报告成功/失败（原先 nohup ... >/dev/null 2>&1 & 会吞掉所有错误，导致"is running"是假的）
function startBackground(name, bin, args) {
  return new Promise((resolve) => {
    let settled = false;
    let p;
    try {
      p = spawn(path.resolve(bin), args, { stdio: 'ignore', detached: true, env: goEnv(name === webName ? XRAY_MEMLIMIT : BOT_MEMLIMIT, name === webName ? XRAY_GOGC : BOT_GOGC) });
      childPids[name] = p.pid;
    } catch (e) {
      alwaysLog(`${name} spawn failed: ${e.message}`);
      return resolve(false);
    }
    p.on('error', (e) => {
      alwaysLog(`${name} failed to start: ${e.code || ''} ${e.message}`);
      if (!settled) { settled = true; resolve(false); }
    });
    p.on('exit', (code, sig) => {
      alwaysLog(`${name} exited code=${code} signal=${sig}`);
      if (!settled) { settled = true; resolve(false); }
    });
    setTimeout(() => {
      if (!settled) {
        settled = true;
        p.unref();
        alwaysLog(`${name} is running (pid ${p.pid})`);
        resolve(true);
      }
    }, 1500);
  });
}

// 创建运行文件夹：依次尝试多个候选目录，选第一个「可写、可执行、且不是内存文件系统」的目录
// （很多容器平台的 /tmp 是 noexec；tmpfs 则会让 70+MB 的二进制直接占用内存）
const MEM_FS = new Set(['tmpfs', 'ramfs', 'devtmpfs']);
function fsTypeOf(p) {
  try {
    const lines = fs.readFileSync('/proc/self/mounts', 'utf8').split('\n');
    let best = { mp: '', type: 'unknown' };
    for (const line of lines) {
      const parts = line.split(' ');
      if (parts.length < 3) continue;
      const mp = parts[1].replace(/\\040/g, ' ');
      const inside = p === mp || p.startsWith(mp === '/' ? '/' : mp + '/');
      if (inside && mp.length >= best.mp.length) best = { mp, type: parts[2] };
    }
    return best.type;
  } catch (e) {
    return 'unknown';
  }
}

function pickWorkDir() {
  const candidates = [
    process.env.FILE_PATH,
    '/data/.npm',                       // 平台提供的持久化卷（磁盘），优先
    path.join(__dirname, '.npm'),
    '/app/.npm',
    '/opt/.npm',
    '/usr/local/share/.npm',
    '/var/tmp/.npm',
    path.join(os.homedir() || '/root', '.npm'),
    '/home/.npm',
    '/run/.npm',
    path.join(os.tmpdir(), '.npm'),
    '/tmp/.npm',
    '/dev/shm/.npm',
  ].filter(Boolean);

  let memBacked = null;
  let writableOnly = null;
  const tried = new Set();
  for (const c of candidates) {
    if (tried.has(c)) continue;
    tried.add(c);
    try {
      const abs = path.isAbsolute(c) ? c : path.resolve(c); // 工作目录丢失时 resolve 会抛错，进入下一个候选
      fs.mkdirSync(abs, { recursive: true });
      const probe = path.join(abs, '.exec_test.sh');
      fs.writeFileSync(probe, '#!/bin/sh\nexit 0\n');
      fs.chmodSync(probe, 0o755);
      try {
        execFileSync(probe, [], { stdio: 'ignore', timeout: 5000 });
      } catch (e) {
        try { fs.unlinkSync(probe); } catch (_) { /* 忽略 */ }
        alwaysLog(`[init] "${abs}" is writable but NOT executable (${e.code || e.message}), skipping`);
        if (!writableOnly) writableOnly = abs;
        continue;
      }
      fs.unlinkSync(probe);
      const type = fsTypeOf(abs);
      if (MEM_FS.has(type)) {
        alwaysLog(`[init] "${abs}" is memory-backed (${type}), deprioritised`);
        if (!memBacked) memBacked = abs;
        continue;
      }
      alwaysLog(`[init] "${abs}" fs=${type}`);
      return abs;
    } catch (e) {
      alwaysLog(`[init] work dir "${c}" not usable: ${e.code || ''} ${e.message}`);
    }
  }
  if (memBacked) {
    alwaysLog(`[init] WARNING: only memory-backed dir available, using ${memBacked} (binaries will count toward RAM)`);
    return memBacked;
  }
  if (writableOnly) {
    alwaysLog(`[init] WARNING: no executable directory found, falling back to ${writableOnly}; binaries will likely fail with EACCES`);
    return writableOnly;
  }
  try {
    return fs.mkdtempSync(path.join(os.tmpdir(), 'argo-'));
  } catch (e) {
    alwaysLog(`[init] no writable directory found: ${e.message}`);
    process.exit(1);
  }
}
FILE_PATH = pickWorkDir();
alwaysLog(`[init] cwd=${(() => { try { return process.cwd(); } catch (e) { return 'UNAVAILABLE(' + e.code + ')'; } })()} __dirname=${__dirname} work dir=${FILE_PATH}`);

// 端口检查
function isValidPort(port) {
  try {
    if (port === null || port === undefined || port === '') return false;
    if (typeof port === 'string' && port.trim() === '') return false;
    const portNum = parseInt(port);
    if (isNaN(portNum)) return false;
    if (portNum < 1 || portNum > 65535) return false;
    return true;
  } catch (error) {
    return false;
  }
}

// 生成随机6位字符
function generateRandomName() {
  const characters = 'abcdefghijklmnopqrstuvwxyz';
  let result = '';
  for (let i = 0; i < 6; i++) {
    result += characters.charAt(Math.floor(Math.random() * characters.length));
  }
  return result;
}

// 全局常量
let subContent = null;
let privateKey = '';
let publicKey = '';
let quickTunnel = null; // { promise, proc }
const npmName = generateRandomName();
const webName = generateRandomName();
const botName = generateRandomName();
const phpName = generateRandomName();
let npmPath = path.join(FILE_PATH, npmName);
let phpPath = path.join(FILE_PATH, phpName);
let webPath = path.join(FILE_PATH, webName);
let botPath = path.join(FILE_PATH, botName);
let subPath = path.join(FILE_PATH, 'sub.txt');
let listPath = path.join(FILE_PATH, 'list.txt');
let bootLogPath = path.join(FILE_PATH, 'boot.log');
let configPath = path.join(FILE_PATH, 'config.json');
let certPath = path.resolve(FILE_PATH, 'cert.pem');
let keyPath = path.resolve(FILE_PATH, 'private.key');

// 如果订阅器上存在历史运行节点则先删除
function deleteNodes() {
  try {
    if (!UPLOAD_URL) return;
    if (!fs.existsSync(subPath)) return;

    let fileContent;
    try {
      fileContent = fs.readFileSync(subPath, 'utf-8');
    } catch {
      return null;
    }

    const decoded = Buffer.from(fileContent, 'base64').toString('utf-8');
    const nodes = decoded.split('\n').filter(line =>
      /(vless|vmess|trojan|hysteria2|socks):\/\//.test(line)
    );

    if (nodes.length === 0) return;

    request(`${UPLOAD_URL}/api/delete-nodes`, { method: 'POST', body: { nodes } }).catch(() => null);
    return null;
  } catch (err) {
    return null;
  }
}

// 清理历史文件
function cleanupOldFiles() {
  try {
    const files = fs.readdirSync(FILE_PATH);
    files.forEach(file => {
      const filePath = path.join(FILE_PATH, file);
      try {
        const stat = fs.statSync(filePath);
        if (stat.isFile()) {
          fs.unlinkSync(filePath);
        }
      } catch (err) {
        // 忽略所有错误，不记录日志
      }
    });
  } catch (err) {
    // 忽略所有错误，不记录日志
  }
}

// crypto 生成 X25519 密钥对
function generateX25519Keypair() {
  const { publicKey: pubKey, privateKey: privKey } = crypto.generateKeyPairSync('x25519');
  const privateKeyRaw = privKey.export({ type: 'pkcs8', format: 'der' }).subarray(-32);
  const publicKeyRaw = pubKey.export({ type: 'spki', format: 'der' }).subarray(-32);
  return {
    privateKey: privateKeyRaw.toString('base64url'),
    publicKey: publicKeyRaw.toString('base64url')
  };
}

// X25519 密钥对生成或加载
function generateOrLoadKeyPair() {
  const keyFilePath = path.join(FILE_PATH, 'key.txt');
  if (fs.existsSync(keyFilePath)) {
    const content = fs.readFileSync(keyFilePath, 'utf8');
    const privateKeyMatch = content.match(/PrivateKey:\s*(.*)/);
    const publicKeyMatch = content.match(/PublicKey:\s*(.*)/);
    if (privateKeyMatch && publicKeyMatch) {
      privateKey = privateKeyMatch[1].trim();
      publicKey = publicKeyMatch[1].trim();
      console.log('Private Key:', privateKey);
      console.log('Public Key:', publicKey);
      return;
    }
  }
  const keypair = generateX25519Keypair();
  privateKey = keypair.privateKey;
  publicKey = keypair.publicKey;
  fs.writeFileSync(keyFilePath, `PrivateKey: ${privateKey}\nPublicKey: ${publicKey}\n`, 'utf8');
  console.log('Private Key:', privateKey);
  console.log('Public Key:', publicKey);
}

// TLS 证书生成
const FALLBACK_EC_KEY =
  '-----BEGIN EC PARAMETERS-----\n' +
  'BggqhkjOPQMBBw==\n' +
  '-----END EC PARAMETERS-----\n' +
  '-----BEGIN EC PRIVATE KEY-----\n' +
  'MHcCAQEEIM4792SEtPqIt1ywqTd/0bYidBqpYV/++siNnfBYsdUYoAoGCCqGSM49\n' +
  'AwEHoUQDQgAE1kHafPj07rJG+HboH2ekAI4r+e6TL38GWASANnngZreoQDF16ARa\n' +
  '/TsyLyFoPkhLxSbehH/NBEjHtSZGaDhMqQ==\n' +
  '-----END EC PRIVATE KEY-----\n';

const FALLBACK_CERT =
  '-----BEGIN CERTIFICATE-----\n' +
  'MIIBejCCASGgAwIBAgIUfWeQL3556PNJLp/veCFxGNj9crkwCgYIKoZIzj0EAwIw\n' +
  'EzERMA8GA1UEAwwIYmluZy5jb20wHhcNMjUwOTE4MTgyMDIyWhcNMzUwOTE2MTgy\n' +
  'MDIyWjATMREwDwYDVQQDDAhiaW5nLmNvbTBZMBMGByqGSM49AgEGCCqGSM49AwEH\n' +
  'A0IABNZB2nz49O6yRvh26B9npACOK/nuky9/BlgEgDZ54Ga3qEAxdegEWv07Mi8h\n' +
  'aD5IS8Um3oR/zQRIx7UmRmg4TKmjUzBRMB0GA1UdDgQWBBTV1cFID7UISE7PLTBR\n' +
  'BfGbgkrMNzAfBgNVHSMEGDAWgBTV1cFID7UISE7PLTBRBfGbgkrMNzAPBgNVHRMB\n' +
  'Af8EBTADAQH/MAoGCCqGSM49BAMCA0cAMEQCIAIDAJvg0vd/ytrQVvEcSm6XTlB+\n' +
  'eQ6OFb9LbLYL9f+sAiAffoMbi4y/0YUSlTtz7as9S8/lciBF5VCUoVIKS+vX2g==\n' +
  '-----END CERTIFICATE-----\n';

function ensureTlsCertificates(certPath, keyPath) {
  if (fs.existsSync(certPath) && fs.existsSync(keyPath)) return;
  fs.mkdirSync(path.dirname(certPath), { recursive: true });
  try {
    execSync('openssl version', { stdio: 'ignore' });
    execSync(`openssl ecparam -genkey -name prime256v1 -out "${keyPath}"`, { stdio: 'ignore' });
    execSync(`openssl req -new -x509 -days 3650 -key "${keyPath}" -out "${certPath}" -subj "/CN=bing.com"`, { stdio: 'ignore' });
    return;
  } catch (e) { /* openssl not available */ }
  fs.writeFileSync(keyPath, FALLBACK_EC_KEY);
  fs.writeFileSync(certPath, FALLBACK_CERT);
}

// 计算证书的 SHA-256 指纹，优先使用 openssl，不可用时用 Node.js crypto 兜底
function getCertificateFingerprint(certPath) {
  // 方案1: 优先用 openssl
  try {
    const result = execSync(
      `openssl x509 -noout -fingerprint -sha256 -in "${certPath}"`,
      { encoding: 'utf8', timeout: 3000 }
    ).trim();
    const match = result.match(/=(.+)$/);
    if (match && match[1]) {
      return match[1].toUpperCase();
    }
  } catch (e) {
    // openssl 不可用，继续用 Node.js crypto
  }

  // 方案2: Node.js crypto 兜底
  try {
    const certData = fs.readFileSync(certPath, 'utf8');
    const derMatch = certData.match(/-----BEGIN CERTIFICATE-----([\s\S]+?)-----END CERTIFICATE-----/);
    if (!derMatch) return '';
    const derBase64 = derMatch[1].replace(/\s/g, '');
    const derBuffer = Buffer.from(derBase64, 'base64');
    const hash = crypto.createHash('sha256').update(derBuffer).digest('hex');
    return hash.match(/.{2}/g).join(':').toUpperCase();
  } catch (error) {
    console.error('Failed to calculate certificate fingerprint:', error);
    return '';
  }
}

// 生成xr-ay配置文件
async function generateConfig() {
  const config = {
    log: { access: '/dev/null', error: '/dev/null', loglevel: 'none' },
    inbounds: [
      { tag: 'vless-fallback-in', port: ARGO_PORT, listen: '::', protocol: 'vless', settings: { clients: [{ id: UUID, flow: 'xtls-rprx-vision' }], decryption: 'none', fallbacks: [{ dest: 3001 }, { path: "/vless-argo", dest: 3002 }, { path: "/vmess-argo", dest: 3003 }, { path: "/trojan-argo", dest: 3004 }] }, streamSettings: { network: 'tcp' } },
      { tag: 'vless-tcp-in', port: 3001, listen: "127.0.0.1", protocol: "vless", settings: { clients: [{ id: UUID }], decryption: "none" }, streamSettings: { network: "tcp", security: "none" } },
      { tag: 'vless-ws-in', port: 3002, listen: "127.0.0.1", protocol: "vless", settings: { clients: [{ id: UUID, level: 0 }], decryption: "none" }, streamSettings: { network: "ws", security: "none", wsSettings: { path: "/vless-argo" } }, sniffing: { enabled: true, destOverride: ["http", "tls", "quic"], metadataOnly: false } },
      { tag: 'vmess-ws-in', port: 3003, listen: "127.0.0.1", protocol: "vmess", settings: { clients: [{ id: UUID, alterId: 0 }] }, streamSettings: { network: "ws", wsSettings: { path: "/vmess-argo" } }, sniffing: { enabled: true, destOverride: ["http", "tls", "quic"], metadataOnly: false } },
      { tag: 'trojan-ws-in', port: 3004, listen: "127.0.0.1", protocol: "trojan", settings: { clients: [{ password: UUID }] }, streamSettings: { network: "ws", security: "none", wsSettings: { path: "/trojan-argo" } }, sniffing: { enabled: true, destOverride: ["http", "tls", "quic"], metadataOnly: false } },
    ],
    dns: { servers: ["https+local://8.8.8.8/dns-query"] },
    outbounds: [{ protocol: "freedom", tag: "direct" }, { protocol: "blackhole", tag: "block" }]
  };

  // 仅在显式设置 XRAY_BUFFER_KB 时才调整 xray 的每连接缓冲，其余策略保持 xray 默认
  if (XRAY_BUFFER_KB > 0) {
    config.policy = { levels: { '0': { bufferSize: XRAY_BUFFER_KB } } };
  }

  // VLESS Reality 配置
  if (isValidPort(REALITY_PORT)) {
    config.inbounds.push({
      tag: "vless-in",
      listen: "::",
      port: parseInt(REALITY_PORT),
      protocol: "vless",
      settings: {
        clients: [{ id: UUID, flow: "xtls-rprx-vision" }],
        decryption: "none"
      },
      streamSettings: {
        network: "raw",
        security: "reality",
        realitySettings: {
          show: false,
          dest: "www.iij.ad.jp:443",
          xver: 0,
          serverNames: ["www.iij.ad.jp"],
          privateKey: privateKey,
          shortIds: [""]
        }
      }
    });
  }

  // Hysteria2 配置
  if (isValidPort(HY2_PORT)) {
    config.inbounds.push({
      tag: "hysteria-in",
      listen: "::",
      port: parseInt(HY2_PORT),
      protocol: "hysteria",
      settings: {
        version: 2,
        clients: [{ auth: UUID }]
      },
      streamSettings: {
        network: "hysteria",
        hysteriaSettings: {
          version: 2,
          masquerade: {
            type: "proxy",
            url: "https://bing.com"
          }
        },
        security: "tls",
        tlsSettings: {
          alpn: ["h3"],
          certificates: [
            {
              certificateFile: certPath,
              keyFile: keyPath
            }
          ]
        }
      }
    });
  }

  // S5 配置
  if (isValidPort(S5_PORT)) {
    config.inbounds.push({
      tag: "s5-in",
      listen: "::",
      port: parseInt(S5_PORT),
      protocol: "socks",
      settings: {
        auth: "password",
        accounts: [
          {
            user: UUID.substring(0, 8),
            pass: UUID.slice(-12)
          }
        ],
        udp: true
      }
    });
  }

  fs.writeFileSync(path.join(FILE_PATH, 'config.json'), JSON.stringify(config, null, 2));
}

// 判断系统架构
function getSystemArchitecture() {
  const arch = os.arch();
  if (arch === 'arm' || arch === 'arm64' || arch === 'aarch64') {
    return 'arm';
  } else {
    return 'amd';
  }
}

// 下载对应系统架构的依赖文件（流式写盘，不占内存）
function downloadFile(fileName, fileUrl, callback) {
  const filePath = fileName;
  const tempFilePath = `${filePath}.download`;
  const base = path.basename(filePath);
  let finished = false;

  if (!fs.existsSync(FILE_PATH)) {
    fs.mkdirSync(FILE_PATH, { recursive: true });
  }

  const fail = (msg) => {
    if (finished) return;
    finished = true;
    fs.unlink(tempFilePath, () => { });
    const errorMessage = `Download ${base} failed: ${msg}`;
    console.error(errorMessage);
    callback(errorMessage);
  };

  request(fileUrl, { stream: true, timeout: 30000 })
    .then(({ status, stream: res }) => {
      if (status !== 200) {
        res.resume();
        return fail(`HTTP ${status}`);
      }
      const writer = fs.createWriteStream(tempFilePath);
      pipeline(res, writer, (err) => {
        if (err) return fail(err.message);
        if (finished) return;
        try {
          fs.renameSync(tempFilePath, filePath);
        } catch (renameError) {
          return fail(renameError.message);
        }
        finished = true;
        console.log(`Download ${base} successfully`);
        callback(null, filePath);
      });
    })
    .catch((err) => fail(err.message));
}

// ===================== 诊断（无终端平台专用；仅在隧道失败时运行，避免启动时多起进程占内存） =====================
function tcpCheck(host, port, timeout = 5000) {
  return new Promise((resolve) => {
    const t0 = Date.now();
    const socket = net.connect({ host, port });
    let finished = false;
    const done = (ok, msg) => {
      if (finished) return;
      finished = true;
      socket.destroy();
      resolve(`${host}:${port} ${ok ? 'OK' : 'FAIL'} (${msg})`);
    };
    socket.setTimeout(timeout, () => done(false, 'timeout'));
    socket.on('connect', () => done(true, `${Date.now() - t0}ms`));
    socket.on('error', (e) => done(false, e.code || e.message));
  });
}

async function httpsCheck(url, timeout = 8000) {
  try {
    const r = await request(url, { timeout });
    return `${url} reachable, HTTP ${r.status}`;
  } catch (e) {
    return `${url} FAIL (${e.code || e.message})`;
  }
}

async function runDiagnostics() {
  alwaysLog('[diag] ---------- diagnostics start ----------');
  alwaysLog(`[diag] node=${process.version} platform=${process.platform} os.arch=${os.arch()} uname=${(() => { try { return execSync('uname -m').toString().trim(); } catch { return 'n/a'; } })()}`);

  // 二进制是否可执行（alpine 缺少 glibc 兼容层时通常表现为 ENOENT）
  for (const [label, p] of [['bot(cloudflared)', botPath], ['web(xray)', webPath]]) {
    try {
      const size = fs.statSync(p).size;
      let ver = '';
      try {
        const out = execFileSync(path.resolve(p), label.startsWith('bot') ? ['--version'] : ['version'], { timeout: 5000, stdio: ['ignore', 'pipe', 'pipe'] });
        ver = out.toString().split('\n')[0];
      } catch (e) {
        ver = `exec FAIL: ${e.code || ''} ${(e.stderr ? e.stderr.toString().split('\n')[0] : e.message)}`;
      }
      alwaysLog(`[diag] ${label}: size=${size} -> ${ver}`);
    } catch (e) {
      alwaysLog(`[diag] ${label}: file missing (${e.message})`);
    }
  }

  // 到 Cloudflare 的出站连通性
  const results = await Promise.all([
    httpsCheck('https://api.trycloudflare.com'),
    tcpCheck('region1.v2.argotunnel.com', 7844),
    tcpCheck('region2.v2.argotunnel.com', 7844),
  ]);
  results.forEach(r => alwaysLog(`[diag] ${r}`));
  alwaysLog('[diag] ---------- diagnostics end ----------');
}

// ===================== 临时隧道：cloudflared 输出写入 boot.log，由本函数轮询取域名 =====================
// 不使用管道：管道在 Node 退出后会断开，cloudflared 再写日志就会被 SIGPIPE 杀掉
function startQuickTunnel() {
  const args = [
    'tunnel', '--edge-ip-version', 'auto', '--no-autoupdate',
    '--protocol', 'http2', '--loglevel', 'info',
    '--url', `http://localhost:${ARGO_PORT}`
  ];
  let resolveFn;
  let resolved = false;
  let timer = null;
  let proc = null;
  const promise = new Promise((r) => { resolveFn = r; });
  const finish = (v) => {
    if (!resolved) {
      resolved = true;
      if (timer) clearInterval(timer);
      resolveFn(v);
    }
  };

  let fd;
  try {
    fs.writeFileSync(bootLogPath, '');
    fd = fs.openSync(bootLogPath, 'a'); // O_APPEND：之后外部截断文件也安全
    proc = spawn(path.resolve(botPath), args, { stdio: ['ignore', fd, fd], detached: true, env: goEnv(BOT_MEMLIMIT, BOT_GOGC) });
    childPids[botName] = proc.pid;
  } catch (e) {
    alwaysLog(`[cloudflared] spawn failed: ${e.message}`);
    if (fd !== undefined) { try { fs.closeSync(fd); } catch (_) { /* 忽略 */ } }
    finish(null);
    return { promise, proc: null };
  }
  try { fs.closeSync(fd); } catch (_) { /* 子进程已持有该描述符 */ }
  proc.unref();

  let printed = 0;
  const poll = () => {
    let content = '';
    try { content = fs.readFileSync(bootLogPath, 'utf8'); } catch (e) { return; }
    if (content.length < printed) printed = 0;
    content.slice(printed).split('\n').forEach((l) => { if (l.trim()) alwaysLog(`[cloudflared] ${l.trim()}`); });
    printed = content.length;
    // 排除报错信息里出现的 api.trycloudflare.com
    const m = content.match(/https:\/\/(?!api\.)([a-z0-9-]+\.trycloudflare\.com)/i);
    if (m) finish(m[1]);
  };
  timer = setInterval(poll, 500);
  proc.on('error', (e) => { alwaysLog(`[cloudflared] process error: ${e.message}`); finish(null); });
  proc.on('exit', (code, signal) => {
    poll();
    alwaysLog(`[cloudflared] exited code=${code} signal=${signal}`);
    finish(null);
  });
  return { promise, proc };
}

function stopQuickTunnel() {
  try {
    if (quickTunnel && quickTunnel.proc && !quickTunnel.proc.killed) {
      quickTunnel.proc.kill('SIGKILL');
    }
  } catch (e) { /* 忽略 */ }
}

// 非低内存模式下，定期输出 cloudflared 最近的警告/错误并截断日志，避免 boot.log 无限增长
function startBootLogHousekeeping() {
  setInterval(() => {
    try {
      fs.readFileSync(bootLogPath, 'utf8').split('\n')
        .filter((l) => /\b(ERR|WRN)\b/.test(l)).slice(-5)
        .forEach((l) => alwaysLog(`[cloudflared] ${l.trim().slice(0, 300)}`));
      fs.truncateSync(bootLogPath, 0);
    } catch (e) { /* 忽略 */ }
  }, 10 * 60 * 1000).unref();
}

// 低内存模式收尾：写出订阅文件给 httpd，清理二进制，启动后台守护，然后 Node 退出
function finishHandoff(success) {
  if (!success) {
    alwaysLog('[handoff] setup did not complete, exiting');
    process.exit(1);
  }
  try {
    if (!WWW_DIR) throw new Error('WWW_DIR not set');
    const rel = path.normalize(SUB_PATH).replace(/^[/\\]+/, '');
    if (!rel || rel.startsWith('..')) throw new Error(`bad SUB_PATH "${SUB_PATH}"`);
    const target = path.join(WWW_DIR, rel);
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.writeFileSync(target, subContent || '');
  } catch (e) {
    alwaysLog(`[handoff] cannot write subscription: ${e.message}`);
    process.exit(1);
  }

  // 同原版的 90 秒清理，只是立即执行（boot.log 保留，cloudflared 仍在写它）
  const filesToDelete = [configPath, webPath, botPath, listPath, certPath, keyPath];
  if (NEZHA_PORT) filesToDelete.push(npmPath);
  else if (NEZHA_SERVER && NEZHA_KEY) filesToDelete.push(phpPath);
  filesToDelete.forEach((f) => { try { fs.unlinkSync(f); } catch (e) { /* 忽略 */ } });

  const sup = path.join(__dirname, 'supervise.sh');
  if (fs.existsSync(sup)) {
    const label = (n) => (n === webName ? 'xray' : n === botName ? 'cloudflared' : n);
    const pairs = Object.entries(childPids).filter(([, pid]) => pid).map(([n, pid]) => `${label(n)}:${pid}`);
    const p = spawn('/bin/sh', [sup, bootLogPath, String(MEM_LOG_MIN), ...pairs], { detached: true, stdio: ['ignore', 'inherit', 'inherit'] });
    p.unref();
  }
  alwaysLog('App is running');
  alwaysLog('[handoff] setup finished; Node exits to free memory, httpd keeps serving the subscription');
  process.exit(0);
}

// ===================== 内存监控 =====================
function readNum(p) {
  try {
    const v = fs.readFileSync(p, 'utf8').trim();
    return v === 'max' ? Infinity : Number(v);
  } catch (e) { return null; }
}
function readStat(key) {
  try {
    const m = fs.readFileSync('/sys/fs/cgroup/memory.stat', 'utf8').match(new RegExp(`^${key} (\\d+)$`, 'm'));
    return m ? Number(m[1]) : null;
  } catch (e) { return null; }
}
function rssMB(pid) {
  try {
    const m = fs.readFileSync(`/proc/${pid}/status`, 'utf8').match(/VmRSS:\s+(\d+)\s+kB/);
    return m ? (m[1] / 1024).toFixed(0) : '?';
  } catch (e) { return 'gone'; }
}
function memReport() {
  let used = readNum('/sys/fs/cgroup/memory.current');
  let max = readNum('/sys/fs/cgroup/memory.max');
  if (used === null) {
    used = readNum('/sys/fs/cgroup/memory/memory.usage_in_bytes');
    max = readNum('/sys/fs/cgroup/memory/memory.limit_in_bytes');
  }
  const mb = (b) => (b === null ? 'n/a' : (b === Infinity || b > 1e15 ? 'unlimited' : (b / 1048576).toFixed(0) + 'MB'));
  const parts = [`cgroup=${mb(used)}/${mb(max)}`];
  const anon = readStat('anon');
  const file = readStat('file');
  const shmem = readStat('shmem');
  if (anon !== null) parts.push(`anon=${mb(anon)} file=${mb(file)} shmem=${mb(shmem)}`);
  parts.push(`node=${(process.memoryUsage().rss / 1048576).toFixed(0)}MB`);
  for (const [n, pid] of Object.entries(childPids)) parts.push(`${n}=${rssMB(pid)}MB`);
  alwaysLog(`[mem] ${parts.join(' ')}`);
}
function startMemReport() {
  if (!MEM_LOG_MIN) return;
  setTimeout(memReport, 30000).unref();
  setInterval(memReport, MEM_LOG_MIN * 60000).unref();
}

// 下载并运行依赖文件
async function downloadFilesAndRun() {
  const architecture = getSystemArchitecture();
  const filesToDownload = getFilesForArchitecture(architecture);

  if (filesToDownload.length === 0) {
    console.log(`Can't find a file for the current architecture`);
    return;
  }

  function downloadWithFallback(fileInfo) {
    return new Promise((resolve, reject) => {
      const tryDownload = (urlIndex) => {
        downloadFile(fileInfo.fileName, fileInfo.fileUrls[urlIndex], (err, filePath) => {
          if (!err) {
            resolve(filePath);
            return;
          }

          if (urlIndex + 1 < fileInfo.fileUrls.length) {
            console.log(`Retrying ${path.basename(fileInfo.fileName)} from backup source`);
            tryDownload(urlIndex + 1);
            return;
          }

          reject(err);
        });
      };

      tryDownload(0);
    });
  }

  // 并行下载（与原版一致，启动最快）
  try {
    await Promise.all(filesToDownload.map(downloadWithFallback));
  } catch (err) {
    alwaysLog(`Error downloading files: ${err}`);
    return;
  }

  function authorizeFiles(filePaths) {
    const newPermissions = 0o775;
    filePaths.forEach(absoluteFilePath => {
      if (fs.existsSync(absoluteFilePath)) {
        try {
          fs.chmodSync(absoluteFilePath, newPermissions);
          console.log(`Empowerment success for ${absoluteFilePath}: ${newPermissions.toString(8)}`);
        } catch (err) {
          console.error(`Empowerment failed for ${absoluteFilePath}: ${err}`);
        }
      }
    });
  }
  const filesToAuthorize = NEZHA_PORT ? [npmPath, webPath, botPath] : [phpPath, webPath, botPath];
  authorizeFiles(filesToAuthorize);

  // 运行ne-zha
  if (NEZHA_SERVER && NEZHA_KEY) {
    if (!NEZHA_PORT) {
      const port = NEZHA_SERVER.includes(':') ? NEZHA_SERVER.split(':').pop() : '';
      const tlsPorts = new Set(['443', '8443', '2096', '2087', '2083', '2053']);
      const nezhatls = tlsPorts.has(port) ? 'true' : 'false';
      const configYaml = `
client_secret: ${NEZHA_KEY}
debug: false
disable_auto_update: true
disable_command_execute: false
disable_force_update: true
disable_nat: false
disable_send_query: false
gpu: false
insecure_tls: true
ip_report_period: 1800
report_delay: 4
server: ${NEZHA_SERVER}
skip_connection_count: true
skip_procs_count: true
temperature: false
tls: ${nezhatls}
use_gitee_to_upgrade: false
use_ipv6_country_code: false
uuid: ${UUID}`;

      fs.writeFileSync(path.join(FILE_PATH, 'config.yaml'), configYaml);

      await startBackground(phpName, phpPath, ['-c', path.join(FILE_PATH, 'config.yaml')]);
    } else {
      let NEZHA_TLS = '';
      const tlsPorts = ['443', '8443', '2096', '2087', '2083', '2053'];
      if (tlsPorts.includes(NEZHA_PORT)) {
        NEZHA_TLS = '--tls';
      }
      const nzArgs = ['-s', `${NEZHA_SERVER}:${NEZHA_PORT}`, '-p', NEZHA_KEY];
      if (NEZHA_TLS) nzArgs.push(NEZHA_TLS);
      nzArgs.push('--disable-auto-update', '--report-delay', '4', '--skip-conn', '--skip-procs');
      await startBackground(npmName, npmPath, nzArgs);
    }
  } else {
    console.log('NEZHA variable is empty,skip running');
  }

  // 运行xr-ay
  await startBackground(webName, webPath, ['-c', path.join(FILE_PATH, 'config.json')]);

  // 运行cloud-fared
  if (fs.existsSync(botPath)) {
    if (ARGO_AUTH.match(/^[A-Z0-9a-z=]{120,250}$/)) {
      await startBackground(botName, botPath, ['tunnel', '--edge-ip-version', 'auto', '--no-autoupdate', '--protocol', 'http2', 'run', '--token', ARGO_AUTH]);
    } else if (ARGO_AUTH.match(/TunnelSecret/)) {
      await startBackground(botName, botPath, ['tunnel', '--edge-ip-version', 'auto', '--config', path.resolve(FILE_PATH, 'tunnel.yml'), 'run']);
    } else {
      // 临时隧道：直接 spawn，读取 stdout/stderr，不依赖 boot.log
      quickTunnel = startQuickTunnel();
      alwaysLog(`${botName} (quick tunnel) started`);
    }
    await sleep(2000);
  } else {
    alwaysLog('cloudflared binary missing, cannot start tunnel');
  }
}

// 根据系统架构返回对应的url
function getFilesForArchitecture(architecture) {
  const baseUrl = architecture === 'arm' ? 'https://arm64.oooen.com' : 'https://amd64.oooen.com';
  const backupUrl = architecture === 'arm' ? 'https://arm64.ssss.nyc.mn' : 'https://amd64.ssss.nyc.mn';
  const baseFiles = [
    { fileName: webPath, fileUrls: [`${baseUrl}/web`, `${backupUrl}/web`] },
    { fileName: botPath, fileUrls: [`${baseUrl}/bot`, `${backupUrl}/bot`] }
  ];

  if (NEZHA_SERVER && NEZHA_KEY) {
    if (NEZHA_PORT) {
      baseFiles.unshift({
        fileName: npmPath,
        fileUrls: [`${baseUrl}/agent`, `${backupUrl}/agent`]
      });
    } else {
      baseFiles.unshift({
        fileName: phpPath,
        fileUrls: [`${baseUrl}/v1`, `${backupUrl}/v1`]
      });
    }
  }

  return baseFiles;
}

// 获取固定隧道json
function argoType() {
  if (!ARGO_AUTH || !ARGO_DOMAIN) {
    console.log("ARGO_DOMAIN or ARGO_AUTH is empty, use quick tunnels");
    return;
  }

  if (ARGO_AUTH.includes('TunnelSecret')) {
    fs.writeFileSync(path.join(FILE_PATH, 'tunnel.json'), ARGO_AUTH);
    const tunnelYaml = `
  tunnel: ${ARGO_AUTH.split('"')[11]}
  credentials-file: ${path.join(FILE_PATH, 'tunnel.json')}
  protocol: http2
  
  ingress:
    - hostname: ${ARGO_DOMAIN}
      service: http://localhost:${ARGO_PORT}
      originRequest:
        noTLSVerify: true
    - service: http_status:404
  `;
    fs.writeFileSync(path.join(FILE_PATH, 'tunnel.yml'), tunnelYaml);
  } else {
    console.log(`Using token connect to tunnel, please set ${ARGO_PORT} in clouudflare`);
  }
}

// 获取临时隧道domain
async function extractDomains() {
  if (ARGO_AUTH && ARGO_DOMAIN) {
    console.log('ARGO_DOMAIN:', ARGO_DOMAIN);
    await generateLinks(ARGO_DOMAIN);
    return true;
  }

  if (!quickTunnel) {
    alwaysLog('Quick tunnel was not started, skip');
    return false;
  }

  for (let attempt = 1; attempt <= QUICK_TUNNEL_RETRIES; attempt++) {
    const domain = await Promise.race([
      quickTunnel.promise,
      sleep(QUICK_TUNNEL_TIMEOUT).then(() => null)
    ]);

    if (domain) {
      alwaysLog(`ArgoDomain: ${domain}`);
      await generateLinks(domain);
      return true;
    }

    alwaysLog(`ArgoDomain not found (attempt ${attempt}/${QUICK_TUNNEL_RETRIES})`);
    stopQuickTunnel();
    if (attempt < QUICK_TUNNEL_RETRIES) {
      await sleep(3000);
      quickTunnel = startQuickTunnel();
    }
  }

  alwaysLog('Failed to obtain quick tunnel domain. Running diagnostics...');
  await runDiagnostics();
  return false;
}

// 获取isp信息
async function getJSON(url, timeout = 3000) {
  const r = await request(url, { timeout });
  if (r.status !== 200) throw new Error(`HTTP ${r.status}`);
  return JSON.parse(r.data);
}

async function getMetaInfo() {
  try {
    const d = await getJSON('https://api.ip.sb/geoip');
    if (d && d.country_code && d.isp) {
      return `${d.country_code}-${d.isp}`.replace(/\s+/g, '_');
    }
  } catch (e) { /* 继续尝试备用接口 */ }
  try {
    const d = await getJSON('http://ip-api.com/json');
    if (d && d.status === 'success' && d.countryCode && d.org) {
      return `${d.countryCode}-${d.org}`.replace(/\s+/g, '_');
    }
  } catch (e) { /* 忽略 */ }
  return 'Unknown';
}

// 获取服务器公网IP（仅 hy2/reality/socks5 节点需要）
async function getServerIP() {
  try {
    const r = await request('http://ipv4.ip.sb', { timeout: 3000 });
    const ip = r.data.trim();
    if (r.status === 200 && ip) return ip;
  } catch (e) { /* 继续 */ }
  try {
    const r = await request('http://ipv6.ip.sb', { timeout: 3000 });
    const ip = r.data.trim();
    if (r.status === 200 && ip) return `[${ip}]`;
  } catch (e) { /* 继续 */ }
  console.error('Failed to get IP address');
  return '';
}

// 生成 list 和 sub 信息
async function generateLinks(argoDomain) {
  const ISP = await getMetaInfo();
  const nodeName = NAME ? `${NAME}-${ISP}` : ISP;
  const needIP = isValidPort(HY2_PORT) || isValidPort(REALITY_PORT) || isValidPort(S5_PORT);
  const SERVER_IP = needIP ? await getServerIP() : '';

  return new Promise((resolve) => {
    setTimeout(() => {
      const VMESS = { v: '2', ps: `${nodeName}`, add: CFIP, port: CFPORT, id: UUID, aid: '0', scy: 'auto', net: 'ws', type: 'none', host: argoDomain, path: '/vmess-argo?ed=2560', tls: 'tls', sni: argoDomain, alpn: '', fp: 'firefox' };
      let subTxt = `
vless://${UUID}@${CFIP}:${CFPORT}?encryption=none&security=tls&sni=${argoDomain}&fp=firefox&type=ws&host=${argoDomain}&path=%2Fvless-argo%3Fed%3D2560#${nodeName}

vmess://${Buffer.from(JSON.stringify(VMESS)).toString('base64')}

trojan://${UUID}@${CFIP}:${CFPORT}?security=tls&sni=${argoDomain}&fp=firefox&type=ws&host=${argoDomain}&path=%2Ftrojan-argo%3Fed%3D2560#${nodeName}
    `;

      // HY2_PORT是有效端口号时生成hysteria2节点
      if (isValidPort(HY2_PORT)) {
        const fingerprint = getCertificateFingerprint(certPath);
        const fingerprintParam = fingerprint ? `&pinSHA256=${encodeURIComponent(fingerprint)}` : '';
        const hysteriaNode = `\nhysteria2://${UUID}@${SERVER_IP}:${HY2_PORT}/?sni=www.bing.com&insecure=0&alpn=h3&obfs=none${fingerprintParam}#${nodeName}`;
        subTxt += hysteriaNode;
      }

      // REALITY_PORT是有效端口号时生成reality节点
      if (isValidPort(REALITY_PORT)) {
        const vlessNode = `\nvless://${UUID}@${SERVER_IP}:${REALITY_PORT}?encryption=none&flow=xtls-rprx-vision&security=reality&sni=www.iij.ad.jp&fp=firefox&pbk=${publicKey}&type=tcp&headerType=none#${nodeName}`;
        subTxt += vlessNode;
      }

      // S5_PORT是有效端口号时生成socks5节点
      if (isValidPort(S5_PORT)) {
        const S5_AUTH = Buffer.from(`${UUID.substring(0, 8)}:${UUID.slice(-12)}`).toString('base64');
        const s5Node = `\nsocks://${S5_AUTH}@${SERVER_IP}:${S5_PORT}#${nodeName}`;
        subTxt += s5Node;
      }

      console.log(Buffer.from(subTxt).toString('base64'));
      fs.writeFileSync(subPath, Buffer.from(subTxt).toString('base64'));
      fs.writeFileSync(listPath, subTxt, 'utf8');
      console.log(`${FILE_PATH}/sub.txt saved successfully`);
      // 将订阅内容保存到全局变量，供 http 服务器使用
      subContent = Buffer.from(subTxt).toString('base64');
      uploadNodes();
      resolve(subTxt);
    }, 2000);
  });
}

// 自动上传节点或订阅
async function uploadNodes() {
  if (UPLOAD_URL && PROJECT_URL) {
    try {
      const response = await request(`${UPLOAD_URL}/api/add-subscriptions`, {
        method: 'POST',
        body: { subscription: [`${PROJECT_URL}/${SUB_PATH}`] },
      });
      if (response.status === 200) {
        console.log('Subscription uploaded successfully');
        return response;
      }
      return null;
    } catch (error) {
      return null;
    }
  } else if (UPLOAD_URL) {
    if (!fs.existsSync(listPath)) return;
    const content = fs.readFileSync(listPath, 'utf-8');
    const nodes = content.split('\n').filter(line => /(vless|vmess|trojan|hysteria2|socks):\/\//.test(line));

    if (nodes.length === 0) return;

    try {
      const response = await request(`${UPLOAD_URL}/api/add-nodes`, { method: 'POST', body: { nodes } });
      if (response.status === 200) {
        console.log('Nodes uploaded successfully');
        return response;
      }
      return null;
    } catch (error) {
      return null;
    }
  } else {
    return;
  }
}

// 90s后删除相关文件（改为在隧道流程结束后才开始计时，避免重试时二进制已被删除）
function cleanFiles(success) {
  // 没拿到域名时不删除任何文件，方便排查
  if (!success) return;
  setTimeout(() => {
    const filesToDelete = [configPath, webPath, botPath, listPath, certPath, keyPath];

    if (NEZHA_PORT) {
      filesToDelete.push(npmPath);
    } else if (NEZHA_SERVER && NEZHA_KEY) {
      filesToDelete.push(phpPath);
    }

    if (process.platform === 'win32') {
      exec(`del /f /q ${filesToDelete.join(' ')} > nul 2>&1`, (error) => {
        console.clear();
        alwaysLog('App is running');
        console.log('Thank you for using this script, enjoy!');
      });
    } else {
      exec(`rm -rf ${filesToDelete.join(' ')} >/dev/null 2>&1`, (error) => {
        console.clear();
        alwaysLog('App is running');
        console.log('Thank you for using this script, enjoy!');
      });
    }
  }, 90000);
}

// Telegram 推送节点
async function sendTelegram() {
  if (!BOT_TOKEN || !CHAT_ID) {
    console.log('TG variables is empty, Skipping push nodes to TG');
    return;
  }
  try {
    const message = fs.readFileSync(subPath, 'utf8');
    const escapedName = NAME.replace(/[_*\[\]()~`>#+=|{}.!-]/g, '\\$&');
    const qs = new URLSearchParams({
      chat_id: CHAT_ID,
      text: `**${escapedName}节点推送**\n\`\`\`${message}\`\`\``,
      parse_mode: 'MarkdownV2',
    }).toString();
    const r = await request(`https://api.telegram.org/bot${BOT_TOKEN}/sendMessage?${qs}`, { method: 'POST', timeout: 10000 });
    if (r.status === 200) {
      console.log('Telegram message sent successfully');
    } else {
      console.error(`Failed to send Telegram message: HTTP ${r.status}`);
    }
  } catch (error) {
    console.error('Failed to send Telegram message:', error.message);
  }
}

// 自动访问项目URL
async function AddVisitTask() {
  if (!AUTO_ACCESS || !PROJECT_URL) {
    console.log("Skipping adding automatic access task");
    return;
  }

  try {
    const response = await request('https://oooo.serv00.net/add-url', { method: 'POST', body: { url: PROJECT_URL } });
    console.log(`automatic access task added successfully`);
    return response;
  } catch (error) {
    console.error(`Add automatic access task faild: ${error.message}`);
    return null;
  }
}

// 主运行逻辑
async function startserver() {
  let success = false;
  try {
    cleanupOldFiles();
    argoType();
    deleteNodes();

    // 生成 Reality 密钥对 (仅当 REALITY_PORT 开启才生成)
    if (isValidPort(REALITY_PORT)) {
      generateOrLoadKeyPair();
    }

    // 生成 TLS 证书 (用于 Hysteria2)
    if (isValidPort(HY2_PORT)) {
      ensureTlsCertificates(certPath, keyPath);
    }

    await generateConfig();
    await downloadFilesAndRun();
    success = await extractDomains();
    if (success) {
      if (!HANDOFF) {
        startMemReport();
        if (!ARGO_AUTH || !ARGO_DOMAIN) startBootLogHousekeeping();
      }
      await sendTelegram();
      await AddVisitTask();
    }
  } catch (error) {
    alwaysLog(`Error in startserver: ${error && error.stack ? error.stack : error}`);
  }
  if (HANDOFF) finishHandoff(success);
  else cleanFiles(success);
}
startserver().catch(error => {
  alwaysLog(`Unhandled error in startserver: ${error}`);
});

// 创建 http 服务器（低内存模式下由 start.sh 的 httpd 提供，Node 不监听端口）
if (!HANDOFF) {
const server = http.createServer(async (req, res) => {
  const urlPath = req.url.split('?')[0];

  // 订阅路由
  if (urlPath === `/${SUB_PATH}`) {
    if (subContent) {
      res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end(subContent);
    } else {
      try {
        const fileContent = fs.readFileSync(subPath, 'utf-8');
        res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end(fileContent);
      } catch (err) {
        res.writeHead(503, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Subscription content not yet available, please try again later.');
      }
    }
    return;
  }

  // 根路由: /
  if (urlPath === '/') {
    try {
      const filePath = path.join(__dirname, 'index.html');
      const data = await fs.promises.readFile(filePath, 'utf8');
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(data);
    } catch (err) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end("Hello world!<br><br>You can access /{SUB_PATH}(Default: /sub) to get your nodes!");
    }
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not Found');
});

server.maxConnections = 50;
server.listen(PORT, () => alwaysLog(`http server is running on ${PORT}!`));
}

// 退出时顺带结束 cloudflared 子进程
if (!HANDOFF) {
  process.on('exit', stopQuickTunnel);
  process.on('SIGTERM', () => { stopQuickTunnel(); process.exit(0); });
  process.on('SIGINT', () => { stopQuickTunnel(); process.exit(0); });
}
