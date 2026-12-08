#!/usr/bin/env node
/**
 * Discovers the real, currently-active GET routes in @aliceo2/bookkeeping by *parsing*
 * lib/server/routers/index.js and lib/server/routers/*.router.js as source text -- never
 * require()-ing them. require()-ing a router file executes its top-level `require('../
 * controllers/...')`, which pulls in a service, which pulls in a DB/Sequelize repository --
 * the same wall that keeps capability metadata read via AST instead of require() in
 * discover_capabilities.js (see README.md). Parsing the AST instead of running it means this
 * never needs a DB connection, Kafka, or any other app config to find out what a route's path
 * (or, from here, its controller file) is.
 *
 * Routes are identified by their *handler* (e.g. "RunsController.getLogsByRunNumberHandler"),
 * not their path -- a path is exactly the kind of thing we want to detect changing, so it
 * can't also be how we find the route to check. resolve_endpoints.js is what turns every real
 * GET route this module finds into a resource, with a real path (this module), real
 * capabilities and a description (both via discover_capabilities.js).
 *
 * Each discovered route also carries `controllerFile`: the absolute path to the .js file that
 * actually defines the handler function, resolved by parsing (never requiring) the router
 * file's own `require(...)` calls, and one level further through `server/controllers/index.js`
 * when a router pulls its controller from that barrel file rather than directly. This is what
 * lets discover_capabilities.js find the handler's source without re-deriving this mapping.
 *
 * Exports `discoverRoutes()` (used by resolve_endpoints.js) and, run directly
 * (`node discover_routes.js`, no input needed), prints every route it found:
 * {"ok": true, "routes": [{"handler", "method", "path", "controllerFile"}, ...]}
 * (path uses "{param}", not Express' ":param", to match the rest of this codebase)
 */

const fs = require("fs");
const path = require("path");
const acorn = require("acorn");

const ROUTERS_DIR = path.join(path.dirname(require.resolve("@aliceo2/bookkeeping/package.json")), "lib", "server", "routers");

function parseFile(file) {
    const source = fs.readFileSync(file, "utf8");
    const comments = [];
    const ast = acorn.parse(source, {
        ecmaVersion: "latest",
        sourceType: "script",
        onComment: comments,
    });
    return { source, ast, comments };
}

// ---- generic: `const X = require('...')`, `const { X } = require('...')`, and nested
// destructuring (`const { dtos: { X } } = require('...')`, seen in controllers pulling DTOs
// through the shared `domain` barrel) at a file's top level ---- //

function collectPatternBindings(pattern, keyPath, reqPath, map) {
    if (pattern.type === "Identifier") {
        map[pattern.name] = { reqPath, keyPath };
        return;
    }
    if (pattern.type !== "ObjectPattern") return; // array-destructured requires don't occur in this codebase
    for (const prop of pattern.properties) {
        if (prop.type !== "Property") continue; // skips RestElement
        const key = prop.key.type === "Identifier" ? prop.key.name
            : prop.key.type === "Literal" ? prop.key.value : null;
        if (key === null) continue;
        collectPatternBindings(prop.value, [...keyPath, key], reqPath, map);
    }
}

// Returns { localName: { reqPath, keyPath } }: keyPath is the property chain to walk after
// require(reqPath) to reach that binding's value -- [] for `const X = require(...)`, ["X"] for
// `const { X } = require(...)`, ["dtos", "X"] for `const { dtos: { X } } = require(...)`.
function parseRequireMap(ast) {
    const map = {};
    for (const stmt of ast.body) {
        if (stmt.type !== "VariableDeclaration") continue;
        for (const decl of stmt.declarations) {
            const call = decl.init;
            if (!call || call.type !== "CallExpression" || call.callee.name !== "require") continue;
            const arg = call.arguments[0];
            if (!arg || arg.type !== "Literal" || typeof arg.value !== "string") continue;
            collectPatternBindings(decl.id, [], arg.value, map);
        }
    }
    return map;
}

// True if `binding` (a parseRequireMap() entry) is the named export `exportName` -- either
// directly (`const X = require('.../exportName[.js]')`) or through one or more levels of
// destructuring whose innermost key is `exportName` (`const { exportName } = ...` or
// `const { ns: { exportName } } = ...`).
function bindingIsNamedExport(binding, exportName) {
    if (!binding) return false;
    if (binding.keyPath.length > 0) return binding.keyPath[binding.keyPath.length - 1] === exportName;
    return path.basename(binding.reqPath).replace(/\.js$/, "") === exportName;
}

// Resolves a require() string to a real file on disk, CommonJS-style (implicit ".js", implicit
// "/index.js" for a directory) -- without ever require()-ing it.
function resolveModulePath(fromFile, reqPath) {
    if (!reqPath.startsWith(".")) return null; // an npm package, not something we can/need to parse further
    const base = path.resolve(path.dirname(fromFile), reqPath);
    if (fs.existsSync(base) && fs.statSync(base).isDirectory()) {
        const indexFile = path.join(base, "index.js");
        return fs.existsSync(indexFile) ? indexFile : null;
    }
    if (fs.existsSync(`${base}.js`)) return `${base}.js`;
    if (fs.existsSync(base)) return base;
    return null;
}

// ---- index.js: which router files are actually wired in (the `routes` array) ---- //

function discoverActiveFiles() {
    const indexFile = path.join(ROUTERS_DIR, "index.js");
    const { ast } = parseFile(indexFile);
    const requireMap = parseRequireMap(ast);

    const routesDecl = ast.body.find(
        (stmt) => stmt.type === "VariableDeclaration" && stmt.declarations.some((d) => d.id.name === "routes"),
    );
    if (!routesDecl) throw new Error("index.js: could not find `const routes = [...]`");
    const routesArray = routesDecl.declarations.find((d) => d.id.name === "routes").init;

    const files = new Set();
    for (const el of routesArray.elements) {
        if (el && el.type === "Identifier" && requireMap[el.name]) {
            const resolved = resolveModulePath(indexFile, requireMap[el.name].reqPath);
            if (resolved) files.add(resolved);
        }
    }
    return [...files];
}

// ---- one router file: the exported route tree ---- //

function findExportedObject(ast) {
    for (const stmt of ast.body) {
        if (stmt.type !== "ExpressionStatement" || stmt.expression.type !== "AssignmentExpression") continue;
        const left = stmt.expression.left;
        const isModuleExports = left.type === "MemberExpression"
            && left.object.type === "Identifier" && left.object.name === "module"
            && left.property.type === "Identifier" && left.property.name === "exports";
        const isExportsDotSomething = left.type === "MemberExpression"
            && left.object.type === "Identifier" && left.object.name === "exports";
        if (isModuleExports || isExportsDotSomething) return stmt.expression.right;
    }
    return null;
}

function literalString(node) {
    return node && node.type === "Literal" && typeof node.value === "string" ? node.value : null;
}

function handlerIdentity(source, controllerNode) {
    if (!controllerNode) return null;
    const target = controllerNode.type === "ArrayExpression"
        ? controllerNode.elements[controllerNode.elements.length - 1]
        : controllerNode;
    return target ? source.slice(target.start, target.end).replace(/\s+/g, " ").trim() : null;
}

function joinPath(parent, segment) {
    const base = parent.replace(/\/+$/, "");
    const rest = String(segment).replace(/^\/+/, "");
    return rest ? `${base}/${rest}` : base || "/";
}

function toParamTemplate(pathStr) {
    return pathStr.replace(/:(\w+)/g, "{$1}");
}

// A router either imports its controller(s) directly (`require('../controllers/x.controller')`)
// or through the shared barrel (`require('../controllers')`, i.e. server/controllers/index.js,
// which just re-`require()`s and re-exports each controller under the same name). One level of
// unwrapping through that barrel is all that's ever used in the real routers, so that's all this
// resolves -- if a route's controller can't be resolved this way, that's surfaced as a real
// error by resolve_endpoints.js (a missing controllerFile fails capability discovery loudly),
// not silently guessed at.
function resolveControllerFile(routerFile, namespaceName, routerRequireMap, barrelCache) {
    const binding = routerRequireMap[namespaceName];
    if (!binding) return null;
    const resolved = resolveModulePath(routerFile, binding.reqPath);
    if (!resolved) return null;

    if (path.basename(resolved) !== "index.js") return resolved; // direct require of a specific controller file

    let barrelMap = barrelCache.get(resolved);
    if (!barrelMap) {
        const { ast } = parseFile(resolved);
        barrelMap = parseRequireMap(ast);
        barrelCache.set(resolved, barrelMap);
    }
    const innerBinding = barrelMap[namespaceName];
    return innerBinding ? resolveModulePath(resolved, innerBinding.reqPath) : null;
}

function walk(source, node, parentPath, routes, routerFile, routerRequireMap, barrelCache) {
    if (!node || node.type !== "ObjectExpression") return;
    const props = {};
    for (const p of node.properties) {
        if (p.type === "Property" && p.key.type === "Identifier") props[p.key.name] = p.value;
    }

    const segment = literalString(props.path);
    const currentPath = segment !== null ? joinPath(parentPath, segment) : parentPath;

    // A node only binds as a route if it has *both* a method and a controller (the real
    // binder in index.js works the same way) -- some nodes exist purely to group children
    // under a shared path prefix.
    const method = literalString(props.method);
    const handler = handlerIdentity(source, props.controller);
    if (method && handler) {
        const namespaceName = handler.includes(".") ? handler.split(".")[0] : handler;
        const controllerFile = resolveControllerFile(routerFile, namespaceName, routerRequireMap, barrelCache);
        routes.push({ method, handler, path: toParamTemplate(currentPath), controllerFile });
    }

    if (props.children && props.children.type === "ArrayExpression") {
        for (const child of props.children.elements) {
            walk(source, child, currentPath, routes, routerFile, routerRequireMap, barrelCache);
        }
    }
}

function discoverRoutes() {
    const routes = [];
    const barrelCache = new Map();
    for (const file of discoverActiveFiles()) {
        const { source, ast } = parseFile(file);
        const requireMap = parseRequireMap(ast);
        walk(source, findExportedObject(ast), "", routes, file, requireMap, barrelCache);
    }
    return routes;
}

module.exports = {
    discoverRoutes,
    // Shared with discover_capabilities.js, which needs the same "parse, don't require()"
    // module-resolution primitives to locate and read the DTO/controller files behind a handler.
    parseFile,
    parseRequireMap,
    resolveModulePath,
    findExportedObject,
    bindingIsNamedExport,
};

// Still runnable standalone (`node discover_routes.js`) for manual inspection/debugging --
// resolve_endpoints.js is what construct_http_to_bookkeeping.py actually calls.
if (require.main === module) {
    try {
        process.stdout.write(JSON.stringify({ ok: true, routes: discoverRoutes() }));
    } catch (err) {
        process.stdout.write(JSON.stringify({ ok: false, error: err.stack }));
    }
}
