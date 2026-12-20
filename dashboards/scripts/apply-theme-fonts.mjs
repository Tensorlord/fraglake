/**
 * apply-theme-fonts.mjs
 *
 * Run AFTER `evidence build` to inject v2_light fonts + CSS into the
 * static build output. Committed to git → durable across clean regen.
 *
 * What it does:
 *   1. Copies theme/v2_light.css → build/v2_light.css
 *   2. Injects into the <head> of every build/**\/*.html:
 *        - <link rel="preconnect" href="https://fonts.googleapis.com">
 *        - <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
 *        - <link href="…Google Fonts URL…" rel="stylesheet">
 *        - <link rel="stylesheet" href="/v2_light.css">
 *
 * Usage (called automatically by `npm run build`):
 *   node scripts/apply-theme-fonts.mjs
 */

import { readFileSync, writeFileSync, copyFileSync, readdirSync, statSync } from 'fs';
import { join, resolve } from 'path';
import { fileURLToPath } from 'url';

const __dirname = fileURLToPath(new URL('.', import.meta.url));
const projectRoot = resolve(__dirname, '..');

const SRC_CSS  = join(projectRoot, 'theme', 'v2_light.css');
const BUILD_DIR = join(projectRoot, 'build');
const DEST_CSS = join(BUILD_DIR, 'v2_light.css');

// The exact font links that live in .evidence/template/src/app.html
const FONT_LINK_TAGS = `\t<!-- v2_light editorial fonts: Fraunces (display serif) + Archivo (grotesque body) + Space Mono (numerals) -->
\t<link rel="preconnect" href="https://fonts.googleapis.com">
\t<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
\t<link href="https://fonts.googleapis.com/css2?family=Fraunces:ital,opsz,wght@0,9..144,400;0,9..144,500;0,9..144,600;0,9..144,700;1,9..144,400&family=Archivo:wght@400;500;600;700&family=Space+Mono:wght@400;700&display=swap" rel="stylesheet">
\t<link rel="stylesheet" href="/v2_light.css">`;

// Insertion marker — inject just before </head>
const HEAD_CLOSE = '</head>';

/**
 * Recursively collect all .html files under a directory.
 */
function findHtml(dir) {
	const entries = readdirSync(dir, { withFileTypes: true });
	const results = [];
	for (const entry of entries) {
		const full = join(dir, entry.name);
		if (entry.isDirectory()) {
			results.push(...findHtml(full));
		} else if (entry.isFile() && entry.name.endsWith('.html')) {
			results.push(full);
		}
	}
	return results;
}

/**
 * Patch a single HTML file: insert font links before </head> if not already present.
 */
function patchHtml(filePath) {
	let content = readFileSync(filePath, 'utf8');
	if (content.includes('v2_light.css')) {
		// Already patched (idempotent)
		return false;
	}
	if (!content.includes(HEAD_CLOSE)) {
		// No </head> found — skip (e.g. fragment files)
		return false;
	}
	content = content.replace(HEAD_CLOSE, `${FONT_LINK_TAGS}\n${HEAD_CLOSE}`);
	writeFileSync(filePath, content, 'utf8');
	return true;
}

// ── Main ──────────────────────────────────────────────────────────────────────

console.log('[apply-theme-fonts] Starting font injection...');

// 1. Copy CSS into build/
try {
	copyFileSync(SRC_CSS, DEST_CSS);
	console.log(`[apply-theme-fonts] Copied theme/v2_light.css → build/v2_light.css`);
} catch (err) {
	console.error(`[apply-theme-fonts] ERROR: Could not copy CSS: ${err.message}`);
	process.exit(1);
}

// 2. Patch all HTML files in build/
let htmlFiles;
try {
	htmlFiles = findHtml(BUILD_DIR);
} catch (err) {
	console.error(`[apply-theme-fonts] ERROR: Could not read build dir: ${err.message}`);
	process.exit(1);
}

let patchedCount = 0;
let skippedCount = 0;
for (const f of htmlFiles) {
	const patched = patchHtml(f);
	if (patched) patchedCount++;
	else skippedCount++;
}

console.log(`[apply-theme-fonts] Patched ${patchedCount} HTML files (${skippedCount} skipped/already patched).`);
console.log('[apply-theme-fonts] Done. Fonts are durable in build/.');
