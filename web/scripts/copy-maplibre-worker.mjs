// MapLibre GL 6 runs its tile parsing in a web worker, loaded from a file
// next to its own script. Next bundles the script but not that file, so we
// serve the worker from public/ (copied from the installed package, so the
// versions always match) and point MapLibre at it with setWorkerUrl.
import { copyFileSync, mkdirSync } from "node:fs";

// public/ holds only this generated file, so it isn't in git: make it.
mkdirSync("public", { recursive: true });
copyFileSync("node_modules/maplibre-gl/dist/maplibre-gl-worker.mjs", "public/maplibre-gl-worker.mjs");
