import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const rootDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const distDir = path.join(rootDir, "dist");
const staticFiles = ["index.html", "main.css", "main.js"];

fs.mkdirSync(distDir, { recursive: true });
for (const file of staticFiles) {
  fs.copyFileSync(path.join(rootDir, file), path.join(distDir, file));
}

console.log(`Copied ${staticFiles.length} static files to dist/`);
