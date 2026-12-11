import express from 'express';
import dotenv from 'dotenv';
import path from 'path';
import fs from 'fs';
import crypto from 'crypto';
import { spawn } from 'child_process';
import { Readable } from 'stream';
import { fileURLToPath } from 'url';
import { Ytdl, chooseFormat, createPoTokenProvider } from '@distube/ytdl-core';

dotenv.config();

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT) || 3000;
const CACHE_DIR = '/tmp/yt-mp3-cache';
if (!fs.existsSync(CACHE_DIR)) {
  fs.mkdirSync(CACHE_DIR, { recursive: true });
}

// Store converted MP3 file metadata by token
const convertedFiles = new Map();

// Clean up cached MP3 files older than 20 minutes
setInterval(() => {
  const now = Date.now();
  for (const [token, item] of convertedFiles.entries()) {
    if (now - item.createdAt > 20 * 60 * 1000) {
      try {
        if (fs.existsSync(item.filePath)) fs.unlinkSync(item.filePath);
      } catch {}
      convertedFiles.delete(token);
    }
  }
}, 5 * 60 * 1000);

// Shared PO token provider & Ytdl instance
let poProviderPromise = null;
function getPoProvider() {
  if (!poProviderPromise) {
    poProviderPromise = createPoTokenProvider().catch((err) => {
      console.warn('PO token provider init warning:', err?.message || err);
      poProviderPromise = null;
      return null;
    });
  }
  return poProviderPromise;
}

async function createYtdlInstance() {
  const provider = await getPoProvider();
  const options = {};
  if (provider) {
    options.getPoToken = provider.getPoToken;
  }
  if (process.env.YOUTUBE_COOKIES) {
    try {
      const cookies = JSON.parse(process.env.YOUTUBE_COOKIES);
      if (Array.isArray(cookies)) options.cookies = cookies;
    } catch {
      // Ignore invalid cookie JSON
    }
  }
  return new Ytdl(options);
}

function extractYouTubeId(input) {
  if (!input || typeof input !== 'string') return null;
  const trimmed = input.trim();
  if (/^[a-zA-Z0-9_-]{11}$/.test(trimmed)) return trimmed;

  const patterns = [
    /(?:https?:\/\/)?(?:www\.|m\.|music\.)?youtube\.com\/watch\?(?:.*&)?v=([a-zA-Z0-9_-]{11})/,
    /(?:https?:\/\/)?youtu\.be\/([a-zA-Z0-9_-]{11})/,
    /(?:https?:\/\/)?(?:www\.|m\.)?youtube\.com\/embed\/([a-zA-Z0-9_-]{11})/,
    /(?:https?:\/\/)?(?:www\.|m\.)?youtube\.com\/shorts\/([a-zA-Z0-9_-]{11})/,
    /(?:https?:\/\/)?(?:www\.|m\.)?youtube\.com\/live\/([a-zA-Z0-9_-]{11})/,
  ];

  for (const pattern of patterns) {
    const match = trimmed.match(pattern);
    if (match && match[1]) return match[1];
  }
  return null;
}

function sanitizeFileName(name) {
  if (!name) return 'YouTube Audio';
  const cleaned = name
    .replace(/[/\\:*?"<>|\x00-\x1F]/g, '')
    .replace(/\s+/g, ' ')
    .trim();
  return cleaned || 'YouTube Audio';
}

function formatBytes(bytes) {
  if (!bytes) return '0 B';
  const k = 1024;
  const sizes = ['B', 'KB', 'MB', 'GB'];
  const i = Math.floor(Math.log(bytes) / Math.log(k));
  return `${parseFloat((bytes / Math.pow(k, i)).toFixed(2))} ${sizes[i]}`;
}

function transcodeStreamToMp3(inputStream, outputPath, bitrate, metadata) {
  return new Promise((resolve, reject) => {
    const ffmpegArgs = [
      '-y',
      '-i', 'pipe:0',
      '-vn',
      '-acodec', 'libmp3lame',
      '-b:a', `${bitrate}k`,
      '-ar', '44100',
      '-id3v2_version', '3',
      '-metadata', `title=${metadata.title}`,
      '-metadata', `artist=${metadata.author}`,
      '-metadata', 'album=YouTube Audio',
      '-f', 'mp3',
      outputPath,
    ];

    const ff = spawn('ffmpeg', ffmpegArgs, { stdio: ['pipe', 'ignore', 'pipe'] });
    let stderrLogs = '';

    ff.stderr.on('data', (chunk) => {
      stderrLogs += chunk.toString();
      if (stderrLogs.length > 4000) {
        stderrLogs = stderrLogs.slice(-4000);
      }
    });

    ff.stdin.on('error', (err) => {
      if (err.code !== 'EPIPE') {
        console.warn('ffmpeg stdin error:', err.message);
      }
    });

    ff.on('error', (err) => {
      reject(new Error(`FFmpeg failed to start: ${err.message}`));
    });

    ff.on('close', (code) => {
      if (code === 0 && fs.existsSync(outputPath)) {
        const stats = fs.statSync(outputPath);
        if (stats.size > 0) {
          resolve(stats.size);
          return;
        }
      }
      reject(new Error(`Audio transcoding failed (code ${code}): ${stderrLogs.slice(-300)}`));
    });

    const nodeStream = inputStream instanceof Readable ? inputStream : Readable.fromWeb(inputStream);
    nodeStream.on('error', (err) => {
      ff.kill('SIGKILL');
      reject(err);
    });
    nodeStream.pipe(ff.stdin);
  });
}

async function main() {
  const app = express();
  app.use(express.json({ limit: '1mb' }));

  app.use('/api', (req, res, next) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    if (req.method === 'OPTIONS') {
      return res.sendStatus(204);
    }
    next();
  });

  // Convert real YouTube video audio to MP3
  app.post('/api/convert', async (req, res) => {
    const rawUrl = req.body?.url || '';
    const requestedBitrate = Number(req.body?.bitrate);
    const bitrate = [128, 192, 256, 320].includes(requestedBitrate) ? requestedBitrate : 320;

    const videoId = extractYouTubeId(rawUrl);
    if (!videoId) {
      return res.status(400).json({ error: 'Please enter a valid YouTube link.' });
    }

    const videoUrl = `https://www.youtube.com/watch?v=${videoId}`;

    try {
      const ytdl = await createYtdlInstance();
      const info = await ytdl.getInfo(videoUrl);

      const title = info.videoDetails?.title || `YouTube Audio ${videoId}`;
      const author = info.videoDetails?.author?.name || 'YouTube';
      const duration = Number(info.videoDetails?.lengthSeconds) || 0;
      const thumbnailUrl =
        info.videoDetails?.thumbnails?.slice(-1)[0]?.url ||
        `https://i.ytimg.com/vi/${videoId}/hqdefault.jpg`;

      let fmt = null;
      try {
        fmt = chooseFormat(info.formats, {
          quality: 'highestaudio',
          filter: { hasAudio: true, hasVideo: false },
        });
      } catch {
        fmt = chooseFormat(info.formats, {
          quality: 'highestaudio',
          filter: { hasAudio: true },
        });
      }

      if (!fmt) {
        return res.status(422).json({ error: 'No audio stream found for this video.' });
      }

      const token = crypto.randomUUID();
      const outputPath = path.join(CACHE_DIR, `${token}.mp3`);

      // Download real audio stream via Ytdl (chunked, unthrottled)
      let audioStream;
      try {
        audioStream = await ytdl.download(videoUrl, {
          format: fmt,
        });
      } catch (dlErr) {
        if (fmt.url) {
          const fallbackRes = await fetch(fmt.url, {
            headers: { 'User-Agent': 'Mozilla/5.0' },
          });
          if (!fallbackRes.ok || !fallbackRes.body) {
            throw dlErr;
          }
          audioStream = fallbackRes.body;
        } else {
          throw dlErr;
        }
      }

      const fileSize = await transcodeStreamToMp3(audioStream, outputPath, bitrate, {
        title,
        author,
      });

      const cleanTitle = sanitizeFileName(title);
      const fileName = `${cleanTitle}.mp3`;

      convertedFiles.set(token, {
        token,
        videoId,
        filePath: outputPath,
        fileName,
        title,
        author,
        thumbnailUrl,
        bitrate,
        fileSize,
        duration,
        createdAt: Date.now(),
      });

      return res.json({
        token,
        videoId,
        title,
        author,
        thumbnailUrl,
        fileName,
        fileSize,
        fileSizeFormatted: formatBytes(fileSize),
        duration,
        bitrate,
      });
    } catch (err) {
      const msg = err?.message || 'Failed to extract audio from YouTube.';
      console.error(`Conversion error for ${videoId}:`, msg);

      if (msg.includes('Sign in to confirm') || msg.includes('bot')) {
        return res.status(422).json({
          error:
            'YouTube temporarily blocked automated extraction from this server IP for this video. Please try another video link.',
        });
      }

      if (msg.includes('live stream')) {
        return res.status(422).json({
          error: 'Live streams cannot be converted directly. Please use a standard uploaded video.',
        });
      }

      return res.status(500).json({
        error: msg,
      });
    }
  });

  // Serve generated MP3 for download or preview playback
  app.get('/api/download', (req, res) => {
    const token = String(req.query.token || '');
    const isPreview = req.query.preview === '1';

    const entry = convertedFiles.get(token);
    if (!entry || !fs.existsSync(entry.filePath)) {
      return res.status(404).json({ error: 'Audio file expired or not found. Please convert again.' });
    }

    res.setHeader('Content-Type', 'audio/mpeg');
    if (!isPreview) {
      const asciiFallback = entry.fileName.replace(/[^\x20-\x7E]/g, '_');
      const encodedName = encodeURIComponent(entry.fileName);
      res.setHeader(
        'Content-Disposition',
        `attachment; filename="${asciiFallback}"; filename*=UTF-8''${encodedName}`
      );
    }

    return res.sendFile(entry.filePath);
  });

  app.use('/api', (_req, res) => {
    return res.status(404).json({ error: 'API endpoint not found.' });
  });

  const distPath = path.join(__dirname, 'dist');
  if (process.env.NODE_ENV === 'production' && fs.existsSync(path.join(distPath, 'index.html'))) {
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  } else {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`yt-mp3-converters server listening on http://0.0.0.0:${PORT}`);
  });
}

main().catch((err) => {
  console.error('Server startup failed:', err);
  process.exit(1);
});
