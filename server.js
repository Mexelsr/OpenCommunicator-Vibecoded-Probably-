import express from "express";
import fs from "node:fs/promises";
import http from "node:http";
import os from "node:os";
import crypto from "node:crypto";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { WebSocket, WebSocketServer } from "ws";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const IS_VERCEL = Boolean(process.env.VERCEL);
const DATA_DIR = IS_VERCEL
  ? path.join(os.tmpdir(), "open-communicator")
  : path.resolve(__dirname, "data");
const DATA_FILE = path.resolve(DATA_DIR, "posts.json");
const PORT = Number(process.env.PORT) || 3000;

const MAX_POST = 2000;
const MAX_COMMENT = 1000;
const MAX_AUTHOR = 40;
const VALID_REACTIONS = new Set(["like", "love", "haha", "wow", "sad", "angry"]);
const ID_RE = /^[a-zA-Z0-9_-]{1,64}$/;
const UNDO_TTL_MS = 30_000;
const MAX_UNDO_ENTRIES = 100;

let posts = [];
const undoStore = new Map();
let writeChain = Promise.resolve();

function uid() {
  return Date.now().toString(36) + crypto.randomBytes(4).toString("hex");
}

function validateAuthor(raw) {
  if (typeof raw !== "string") return null;
  const clean = raw.trim().replace(/\s+/g, " ");
  if (!clean || clean.length > MAX_AUTHOR) return null;
  return clean;
}

function validateText(raw, maxLen) {
  if (typeof raw !== "string") return null;
  const clean = raw.trim();
  if (!clean || clean.length > maxLen) return null;
  return clean;
}

function validateId(raw) {
  return typeof raw === "string" && ID_RE.test(raw) ? raw : null;
}

function normalizeComment(raw) {
  if (!raw || typeof raw !== "object") return null;
  const id = validateId(raw.id) || uid();
  const author = validateAuthor(raw.author);
  const text = validateText(raw.text, MAX_COMMENT);
  if (!author || !text) return null;
  const createdAt = typeof raw.createdAt === "number" && Number.isFinite(raw.createdAt)
    ? raw.createdAt
    : Date.now();
  const reactions = {};
  if (raw.reactions && typeof raw.reactions === "object" && !Array.isArray(raw.reactions)) {
    for (const [k, v] of Object.entries(raw.reactions)) {
      const user = validateAuthor(k);
      if (user && VALID_REACTIONS.has(v)) reactions[user] = v;
    }
  }
  const replies = Array.isArray(raw.replies)
    ? raw.replies.map(normalizeComment).filter(Boolean).slice(0, 200)
    : [];
  const out = { id, author, text, createdAt, reactions, replies };
  if (raw.edited === true) out.edited = true;
  return out;
}

function normalizePost(raw) {
  if (!raw || typeof raw !== "object") return null;
  const id = validateId(raw.id) || uid();
  const author = validateAuthor(raw.author);
  const text = validateText(raw.text, MAX_POST);
  if (!author || !text) return null;
  const createdAt = typeof raw.createdAt === "number" && Number.isFinite(raw.createdAt)
    ? raw.createdAt
    : Date.now();
  const reactions = {};
  if (raw.reactions && typeof raw.reactions === "object" && !Array.isArray(raw.reactions)) {
    for (const [k, v] of Object.entries(raw.reactions)) {
      const user = validateAuthor(k);
      if (user && VALID_REACTIONS.has(v)) reactions[user] = v;
    }
  }
  const comments = Array.isArray(raw.comments)
    ? raw.comments.map(normalizeComment).filter(Boolean).slice(0, 500)
    : [];
  const savedBy = Array.isArray(raw.savedBy)
    ? [...new Set(raw.savedBy.map(validateAuthor).filter(Boolean))].slice(0, 500)
    : [];
  const out = { id, author, text, createdAt, reactions, comments, savedBy };
  if (raw.edited === true) out.edited = true;
  return out;
}

function findById(id, list = posts) {
  for (let i = 0; i < list.length; i++) {
    const item = list[i];
    if (item.id === id) return { item, parentList: list, index: i };
    const children = item.comments || item.replies;
    if (children) {
      const found = findById(id, children);
      if (found) return found;
    }
  }
  return null;
}

async function loadPostsFromDisk() {
  try {
    await fs.mkdir(DATA_DIR, { recursive: true });
    const raw = await fs.readFile(DATA_FILE, "utf8");
    const parsed = JSON.parse(raw);
    if (Array.isArray(parsed)) {
      posts = parsed.map(normalizePost).filter(Boolean);
    }
  } catch (err) {
    if (err?.code !== "ENOENT") {
      console.warn("Could not load saved posts, starting empty:", err.message);
    }
    posts = [];
  }
}

function persistPosts() {
  const snapshot = JSON.stringify(posts);
  const tmpFile = `${DATA_FILE}.tmp`;
  writeChain = writeChain
    .then(async () => {
      await fs.mkdir(DATA_DIR, { recursive: true });
      await fs.writeFile(tmpFile, snapshot, "utf8");
      await fs.rename(tmpFile, DATA_FILE);
    })
    .catch((err) => {
      console.error("Failed to persist posts:", err);
    });
  return writeChain;
}

function pruneUndoStore() {
  const now = Date.now();
  for (const [token, entry] of undoStore.entries()) {
    if (entry.expiresAt <= now) undoStore.delete(token);
  }
  while (undoStore.size > MAX_UNDO_ENTRIES) {
    const oldestKey = undoStore.keys().next().value;
    undoStore.delete(oldestKey);
  }
}

const app = express();
app.disable("x-powered-by");
app.use(express.json({ limit: "64kb" }));

let httpServer = null;
let wss = null;

function broadcast(payload) {
  if (!wss) return;
  const msg = JSON.stringify(payload);
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg);
    }
  }
}

if (!IS_VERCEL) {
  httpServer = http.createServer(app);
  wss = new WebSocketServer({
    server: httpServer,
    path: "/ws",
    maxPayload: 64 * 1024,
  });

  wss.on("connection", (ws) => {
    ws.isAlive = true;
    ws.on("pong", () => {
      ws.isAlive = true;
    });
    ws.send(JSON.stringify({ type: "sync:full", posts }));
  });

  const heartbeat = setInterval(() => {
    for (const ws of wss.clients) {
      if (ws.isAlive === false) {
        ws.terminate();
        continue;
      }
      ws.isAlive = false;
      ws.ping();
    }
  }, 30_000);

  wss.on("close", () => clearInterval(heartbeat));
}

app.get("/api/posts", (_req, res) => {
  res.json({ posts });
});

app.post("/api/posts", async (req, res) => {
  const author = validateAuthor(req.body?.author);
  const text = validateText(req.body?.text, MAX_POST);
  if (!author || !text) {
    return res.status(400).json({ error: "Valid author and post text are required." });
  }
  const post = {
    id: uid(),
    author,
    text,
    createdAt: Date.now(),
    reactions: {},
    comments: [],
    savedBy: [],
  };
  posts.unshift(post);
  await persistPosts();
  broadcast({ type: "post:created", post });
  res.status(201).json({ post });
});

app.post("/api/posts/migrate", async (req, res) => {
  if (posts.length > 0) {
    return res.json({ posts, migrated: false });
  }
  const incoming = req.body?.posts;
  if (!Array.isArray(incoming) || incoming.length === 0) {
    return res.json({ posts, migrated: false });
  }
  const normalized = incoming.slice(0, 50).map(normalizePost).filter(Boolean);
  if (normalized.length === 0) {
    return res.json({ posts, migrated: false });
  }
  posts = normalized;
  await persistPosts();
  broadcast({ type: "sync:full", posts });
  res.status(201).json({ posts, migrated: true });
});

app.post("/api/items/:targetId/comments", async (req, res) => {
  const targetId = validateId(req.params.targetId);
  const author = validateAuthor(req.body?.author);
  const text = validateText(req.body?.text, MAX_COMMENT);
  if (!targetId || !author || !text) {
    return res.status(400).json({ error: "Valid targetId, author, and comment text are required." });
  }
  const found = findById(targetId);
  if (!found) {
    return res.status(404).json({ error: "Target post or comment not found." });
  }
  const children = found.item.comments || found.item.replies;
  if (!Array.isArray(children)) {
    return res.status(400).json({ error: "Target cannot receive replies." });
  }
  const comment = {
    id: uid(),
    author,
    text,
    createdAt: Date.now(),
    reactions: {},
    replies: [],
  };
  children.push(comment);
  await persistPosts();
  broadcast({ type: "comment:created", targetId, comment });
  res.status(201).json({ comment });
});

app.patch("/api/items/:id", async (req, res) => {
  const id = validateId(req.params.id);
  const author = validateAuthor(req.body?.author);
  if (!id || !author) {
    return res.status(400).json({ error: "Valid id and author are required." });
  }
  const found = findById(id);
  if (!found) {
    return res.status(404).json({ error: "Item not found." });
  }
  if (found.item.author !== author) {
    return res.status(403).json({ error: "Only the author can edit this item." });
  }
  const isPost = posts.includes(found.item);
  const text = validateText(req.body?.text, isPost ? MAX_POST : MAX_COMMENT);
  if (!text) {
    return res.status(400).json({ error: "Text cannot be empty or exceed maximum length." });
  }
  if (found.item.text !== text) {
    found.item.text = text;
    found.item.edited = true;
    await persistPosts();
    broadcast({ type: "item:updated", id, text, edited: true });
  }
  res.json({ item: found.item });
});

app.delete("/api/items/:id", async (req, res) => {
  const id = validateId(req.params.id);
  const author = validateAuthor(req.body?.author);
  if (!id || !author) {
    return res.status(400).json({ error: "Valid id and author are required." });
  }
  const found = findById(id);
  if (!found) {
    return res.status(404).json({ error: "Item not found." });
  }
  if (found.item.author !== author) {
    return res.status(403).json({ error: "Only the author can delete this item." });
  }
  const isPost = posts.includes(found.item);
  const [removed] = found.parentList.splice(found.index, 1);

  pruneUndoStore();
  const undoToken = crypto.randomBytes(16).toString("hex");
  let parentId = null;
  if (!isPost) {
    for (const p of posts) {
      const searchParent = (node) => {
        const list = node.comments || node.replies || [];
        if (list === found.parentList) return node.id;
        for (const child of list) {
          const hit = searchParent(child);
          if (hit) return hit;
        }
        return null;
      };
      parentId = searchParent(p);
      if (parentId) break;
    }
  }
  undoStore.set(undoToken, {
    author,
    item: structuredClone(removed),
    isPost,
    parentId,
    index: found.index,
    expiresAt: Date.now() + UNDO_TTL_MS,
  });

  await persistPosts();
  broadcast({ type: "item:deleted", id });
  res.json({ deleted: true, isPost, undoToken });
});

app.post("/api/undo", async (req, res) => {
  const undoToken = typeof req.body?.undoToken === "string" ? req.body.undoToken : "";
  const author = validateAuthor(req.body?.author);
  const entry = undoStore.get(undoToken);
  if (!entry || entry.expiresAt <= Date.now() || entry.author !== author) {
    return res.status(404).json({ error: "Undo window expired or invalid." });
  }
  undoStore.delete(undoToken);
  if (entry.isPost) {
    const idx = Math.min(entry.index, posts.length);
    posts.splice(idx, 0, entry.item);
  } else if (entry.parentId) {
    const parent = findById(entry.parentId);
    const list = parent?.item?.comments || parent?.item?.replies;
    if (!list) {
      return res.status(409).json({ error: "Parent item no longer exists." });
    }
    const idx = Math.min(entry.index, list.length);
    list.splice(idx, 0, entry.item);
  }
  await persistPosts();
  broadcast({ type: "sync:full", posts });
  res.json({ restored: true, posts });
});

app.post("/api/items/:id/reactions", async (req, res) => {
  const id = validateId(req.params.id);
  const author = validateAuthor(req.body?.author);
  const type = req.body?.type;
  const force = req.body?.force === true;
  if (!id || !author || !VALID_REACTIONS.has(type)) {
    return res.status(400).json({ error: "Valid id, author, and reaction type are required." });
  }
  const found = findById(id);
  if (!found) {
    return res.status(404).json({ error: "Item not found." });
  }
  const reactions = found.item.reactions;
  let nextReaction = null;
  if (!force && reactions[author] === type) {
    delete reactions[author];
  } else {
    reactions[author] = type;
    nextReaction = type;
  }
  await persistPosts();
  broadcast({ type: "item:reacted", id, user: author, reaction: nextReaction });
  res.json({ reactions });
});

app.post("/api/posts/:id/save", async (req, res) => {
  const id = validateId(req.params.id);
  const author = validateAuthor(req.body?.author);
  if (!id || !author) {
    return res.status(400).json({ error: "Valid post id and author are required." });
  }
  const post = posts.find((p) => p.id === id);
  if (!post) {
    return res.status(404).json({ error: "Post not found." });
  }
  const idx = post.savedBy.indexOf(author);
  let saved;
  if (idx >= 0) {
    post.savedBy.splice(idx, 1);
    saved = false;
  } else {
    post.savedBy.push(author);
    saved = true;
  }
  await persistPosts();
  broadcast({ type: "post:saved", id, user: author, saved });
  res.json({ saved, savedBy: post.savedBy });
});

app.use("/api", (_req, res) => {
  res.status(404).json({ error: "API route not found." });
});

app.get(["/", "/index.html"], (_req, res) => {
  res.sendFile(path.join(__dirname, "index.html"));
});

app.get("/main.css", (_req, res) => {
  res.sendFile(path.join(__dirname, "main.css"));
});

app.get("/main.js", (_req, res) => {
  res.sendFile(path.join(__dirname, "main.js"));
});

app.use((_req, res) => {
  res.sendFile(path.join(__dirname, "index.html"));
});

await loadPostsFromDisk();
if (!IS_VERCEL && httpServer) {
  httpServer.listen(PORT, "0.0.0.0", () => {
    console.log(`Open Communicator listening on http://0.0.0.0:${PORT}`);
  });
}

export default app;
