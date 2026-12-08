#!/usr/bin/env node
/**
 * Discovers a resource's capabilities (pagination, sortable columns, flat query params and
 * which are required, an `include` toggle, whether it has a `filter`) straight from the real
 * @aliceo2/bookkeeping source -- nothing here is hand-typed.
 *
 * Two real shapes exist upstream, handled two different ways:
 *
 * 1. Most handlers validate against a standalone `GetXDto.js` file (a plain Joi schema, always
 *    `module.exports`'d directly). Those files turn out to be safe to `require()` after all --
 *    tested directly: requiring GetAllRunsDto.js (whose `page` key pulls in PaginationDto ->
 *    config/index.js -> database/Kafka/JWT/OpenID/gRPC config) does not throw, matching what
 *    build_query.js already relies on for GetAllLogsDto.js. So this path just requires the file
 *    and reads Joi's own `.describe()` output -- which normalizes *every* way of expressing
 *    "sortable by these columns" (a `DtoFactory.order([...])` call or a hand-written
 *    `Joi.object({...}).xor(...)`) to the same `{type: "object", keys: {...}}` shape, with
 *    `.xor()` surfaced as `dependencies: [{rel: "xor", ...}]`. That sidesteps the shape
 *    inconsistency that made hand-typing seem necessary in the first place -- Joi's own
 *    introspection already speaks one uniform vocabulary, so nothing here has to.
 *
 * 2. A handful of handlers build their query schema inline, as a `DtoFactory.queryOnly({...})` /
 *    `.paramsOnly({...})` / `.bodyOnly({...})` call argument sitting directly inside the
 *    controller function body (e.g. StatisticsController's `from`/`to` handlers, or
 *    DataPassesController's inline `filter`/`page`/`sort`). There's no file to require() for
 *    these -- the object literal only exists once the function actually runs, with a real
 *    request. So this path reads the literal via AST instead: object keys are the field names,
 *    a `.required()` call anywhere in a field's Joi chain marks it required, and
 *    `DtoFactory.order([...])` / `Joi.object({...}).xor(...)` are recognised by call shape for
 *    `sort` -- the same two shapes `.describe()` normalizes in path 1, just read by hand because
 *    there's nothing to require() here.
 *
 * Also exports `discoverAbout({ handler, controllerFile })`: every resource's one-line
 * description, built the same way -- the handler's own leading JSDoc comment (nearly every real
 * handler has one), or failing that a phrase derived straight from the handler name itself.
 * There is no hand-typed description file; this is the only source for "about" text.
 *
 * Exports `discoverCapabilities({ handler, controllerFile })` and `discoverAbout(...)`, both
 * used by resolve_endpoints.js.
 */

const { parseFile, parseRequireMap, resolveModulePath, bindingIsNamedExport } = require("./discover_routes.js");

function emptyCapabilities() {
    return { page: false, sort: null, sortSingle: false, filters: null, include: null, query: [], requiredQuery: [] };
}

// ---- generic tiny AST helpers (acorn nodes are plain objects; no acorn-walk dependency needed) ---- //

function walkAst(node, visit) {
    if (!node || typeof node !== "object") return;
    if (Array.isArray(node)) {
        for (const item of node) walkAst(item, visit);
        return;
    }
    if (typeof node.type === "string") visit(node);
    for (const key of Object.keys(node)) {
        if (key === "type" || key === "start" || key === "end" || key === "loc" || key === "range") continue;
        const value = node[key];
        if (value && typeof value === "object") walkAst(value, visit);
    }
}

function findLocalConst(ast, name) {
    for (const stmt of ast.body) {
        if (stmt.type !== "VariableDeclaration") continue;
        for (const decl of stmt.declarations) {
            if (decl.id.type === "Identifier" && decl.id.name === name && decl.init) return decl.init;
        }
    }
    return null;
}

function calleeDottedName(callee) {
    if (callee.type === "Identifier") return callee.name;
    if (callee.type === "MemberExpression" && callee.property.type === "Identifier") {
        const objectName = callee.object.type === "Identifier" ? callee.object.name : "";
        return `${objectName}.${callee.property.name}`;
    }
    return null;
}

function chainHasRequiredCall(node) {
    let cur = node;
    while (cur && cur.type === "CallExpression") {
        if (cur.callee.type === "MemberExpression" && cur.callee.property.type === "Identifier"
            && cur.callee.property.name === "required") {
            return true;
        }
        cur = cur.callee.type === "MemberExpression" ? cur.callee.object : null;
    }
    return false;
}

function extractObjectKeys(objExpr) {
    if (!objExpr || objExpr.type !== "ObjectExpression") return [];
    return objExpr.properties
        .filter((p) => p.type === "Property" && p.key.type === "Identifier")
        .map((p) => p.key.name);
}

// ---- locating the handler function's AST node inside its controller file ---- //

// Returns { fnNode, containerNode }: fnNode is the function itself (what discoverCapabilities
// reads), containerNode is the enclosing top-level statement (what a JSDoc comment, if any,
// sits directly above -- e.g. above the `const` in `const listRuns = async (...) => {...}`,
// not above the arrow function expression itself).
function findHandlerFunctionNode(ast, methodName) {
    for (const stmt of ast.body) {
        if (stmt.type === "VariableDeclaration") {
            for (const decl of stmt.declarations) {
                if (decl.id.type === "Identifier" && decl.id.name === methodName && decl.init) {
                    return { fnNode: decl.init, containerNode: stmt };
                }
            }
        } else if (stmt.type === "FunctionDeclaration" && stmt.id && stmt.id.name === methodName) {
            return { fnNode: stmt, containerNode: stmt };
        } else if (stmt.type === "ExpressionStatement" && stmt.expression.type === "AssignmentExpression") {
            const left = stmt.expression.left;
            const isExportsProp = left.type === "MemberExpression" && left.property.type === "Identifier"
                && left.property.name === methodName
                && (
                    (left.object.type === "Identifier" && left.object.name === "exports")
                    || (left.object.type === "MemberExpression" && left.object.object.type === "Identifier"
                        && left.object.object.name === "module" && left.object.property.name === "exports")
                );
            if (isExportsProp) return { fnNode: stmt.expression.right, containerNode: stmt };
        }
    }
    return null;
}

// The JSDoc-style block comment directly above containerNode, if any (only whitespace between
// the comment's end and the statement's start) -- its first non-tag line, e.g. "Route to fetch
// all the lhc fills that are ended in a given period" above
// getAllLhcFillsWithStableBeamsEndedInPeriodHandler. This is every resource's description --
// see discoverAbout() below.
function describeFromLeadingComment(comments, containerNode, source) {
    let best = null;
    for (const comment of comments) {
        if (comment.type !== "Block" || comment.end > containerNode.start) continue;
        if (source.slice(comment.end, containerNode.start).trim() !== "") continue;
        if (!best || comment.end > best.end) best = comment;
    }
    if (!best) return null;

    const firstLine = best.value
        .split("\n")
        .map((line) => line.replace(/^\s*\*+\s?/, "").trim())
        .find((line) => line && !line.startsWith("@"));
    return firstLine || null;
}

function findDtoValidatorArg(fnNode) {
    let found;
    walkAst(fnNode.body, (node) => {
        if (found !== undefined) return;
        if (node.type === "CallExpression" && node.callee.type === "Identifier" && node.callee.name === "dtoValidator") {
            found = node.arguments[0] || null;
        }
    });
    return found === undefined ? null : found;
}

// ---- path 1: a standalone DTO file -- require() it for real and read Joi's own .describe() ---- //

function capabilitiesFromDescribedQuery(queryNode) {
    const result = emptyCapabilities();
    if (!queryNode || !queryNode.keys) return result;

    for (const [key, node] of Object.entries(queryNode.keys)) {
        if (key === "token") continue;
        if (key === "page") {
            result.page = true;
        } else if (key === "sort" && node.keys) {
            result.sort = Object.keys(node.keys);
            result.sortSingle = (node.dependencies || []).some((dep) => dep.rel === "xor");
        } else if (key === "include" && node.keys) {
            result.include = Object.keys(node.keys);
        } else if (key === "filter" && node.keys) {
            result.filters = Object.keys(node.keys); // field names only -- live validation wiring is separate, see resolve_endpoints.js
        } else {
            result.query.push(key);
            if (node.flags && node.flags.presence === "required") result.requiredQuery.push(key);
        }
    }
    return result;
}

function capabilitiesFromDtoFile(dtoFile, keyPath) {
    let value;
    try {
        // eslint-disable-next-line global-require, import/no-dynamic-require
        value = require(dtoFile);
    } catch (err) {
        throw new Error(`discover_capabilities: requiring ${dtoFile} failed: ${err.message}`);
    }
    for (const key of keyPath) value = value && value[key];
    if (!value || typeof value.describe !== "function") {
        throw new Error(`discover_capabilities: ${dtoFile}${keyPath.map((k) => `.${k}`).join("")} is not a Joi schema`);
    }
    const described = value.describe();
    return capabilitiesFromDescribedQuery(described.keys && described.keys.query);
}

// ---- path 2: an inline `DtoFactory.queryOnly({...})` literal inside the controller function ---- //

function analyzeInlineSortValue(valueNode, ast) {
    let node = valueNode;
    if (node.type === "Identifier") {
        const local = findLocalConst(ast, node.name);
        if (local) node = local;
    }
    if (node.type !== "CallExpression") return { columns: null, single: false };

    const dotted = calleeDottedName(node.callee);
    if (dotted && dotted.endsWith(".order")) {
        const arg = node.arguments[0];
        if (arg && arg.type === "ArrayExpression") {
            return { columns: arg.elements.filter((e) => e.type === "Literal").map((e) => e.value), single: false };
        }
        if (arg && arg.type === "Literal") return { columns: [arg.value], single: false };
        return { columns: null, single: false };
    }
    // `Joi.object({...}).xor(...)` -- callee.object is itself the Joi.object(...) call.
    if (node.callee.type === "MemberExpression" && node.callee.property.name === "xor"
        && node.callee.object.type === "CallExpression") {
        return { columns: extractObjectKeys(node.callee.object.arguments[0]), single: true };
    }
    if (dotted === "Joi.object") {
        return { columns: extractObjectKeys(node.arguments[0]), single: false };
    }
    return { columns: null, single: false };
}

function isPaginationDtoRef(valueNode, requireMap) {
    return valueNode.type === "Identifier" && bindingIsNamedExport(requireMap[valueNode.name], "PaginationDto");
}

function capabilitiesFromInlineObject(objExpr, ast, requireMap) {
    const result = emptyCapabilities();
    for (const prop of objExpr.properties) {
        if (prop.type !== "Property" || prop.key.type !== "Identifier") continue;
        const key = prop.key.name;
        const value = prop.value;
        if (key === "token") continue;

        if (key === "page") {
            result.page = isPaginationDtoRef(value, requireMap);
        } else if (key === "sort") {
            const { columns, single } = analyzeInlineSortValue(value, ast);
            result.sort = columns;
            result.sortSingle = single;
        } else if (key === "include" && value.type === "ObjectExpression") {
            result.include = extractObjectKeys(value);
        } else if (key === "filter" && value.type === "ObjectExpression") {
            result.filters = extractObjectKeys(value); // field names only -- see resolve_endpoints.js for live-validation wiring
        } else {
            result.query.push(key);
            if (chainHasRequiredCall(value)) result.requiredQuery.push(key);
        }
    }
    return result;
}

function unwrapToObjectExpression(node) {
    if (!node) return null;
    if (node.type === "ObjectExpression") return node;
    if (node.type === "CallExpression" && calleeDottedName(node.callee) === "Joi.object") {
        return unwrapToObjectExpression(node.arguments[0]);
    }
    return null;
}

// ---- top-level dispatch ---- //

function discoverCapabilities({ handler, controllerFile }) {
    const methodName = handler.includes(".") ? handler.split(".").pop() : handler;
    const { ast } = parseFile(controllerFile);
    const requireMap = parseRequireMap(ast);

    const located = findHandlerFunctionNode(ast, methodName);
    if (!located) {
        throw new Error(`discover_capabilities: could not find a function body for "${methodName}" in ${controllerFile}`);
    }
    const { fnNode } = located;

    const argNode = findDtoValidatorArg(fnNode);
    if (!argNode) return emptyCapabilities(); // no dtoValidator call at all -> no query capabilities

    if (argNode.type === "Identifier") {
        const binding = requireMap[argNode.name];
        if (!binding) return emptyCapabilities();
        const dtoFile = resolveModulePath(controllerFile, binding.reqPath);
        if (!dtoFile) return emptyCapabilities();
        return capabilitiesFromDtoFile(dtoFile, binding.keyPath);
    }

    if (argNode.type === "CallExpression") {
        const dotted = calleeDottedName(argNode.callee);
        if (!dotted || !dotted.includes(".")) return emptyCapabilities();
        const [nsName, method] = dotted.split(".");
        const isDtoFactory = bindingIsNamedExport(requireMap[nsName], "DtoFactory");

        if (isDtoFactory && (method === "paramsOnly" || method === "bodyOnly")) return emptyCapabilities();
        if (isDtoFactory && method === "queryOnly") {
            if (argNode.arguments.length === 0) return emptyCapabilities();
            const objExpr = unwrapToObjectExpression(argNode.arguments[0]);
            return objExpr ? capabilitiesFromInlineObject(objExpr, ast, requireMap) : emptyCapabilities();
        }
        if (dotted === "Joi.object") {
            const objExpr = unwrapToObjectExpression(argNode);
            return objExpr ? capabilitiesFromInlineObject(objExpr, ast, requireMap) : emptyCapabilities();
        }
    }

    return emptyCapabilities();
}

// Last resort when a handler has no leading JSDoc comment either: a readable phrase built
// straight from the handler's own method name, e.g.
// "DplProcessController.getAllDplDetectorsWithExecutedProcessesByRunHandler" ->
// "All dpl detectors with executed processes by run." Not pretty, but never wrong, since it's
// built from the same identifier Bookkeeping itself uses -- see resourceKeyFromHandler in
// resolve_endpoints.js for the sibling derivation used for the resource's *name*.
function readablePhraseFromHandler(handler) {
    const method = handler.includes(".") ? handler.split(".").pop() : handler;
    const words = method
        .replace(/Handler$/, "")
        .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
        .replace(/([A-Z]+)([A-Z][a-z])/g, "$1 $2")
        .toLowerCase()
        .split(/\s+/)
        .filter(Boolean);
    if (words.length === 0) return null;
    return `${words[0][0].toUpperCase()}${words[0].slice(1)} ${words.slice(1).join(" ")}.`.trim();
}

// Every resource's description: the handler's own leading JSDoc comment where one exists,
// otherwise a phrase derived from the handler name itself. Never returns null -- an "about"
// field is expected to always be a usable string.
function discoverAbout({ handler, controllerFile }) {
    const methodName = handler.includes(".") ? handler.split(".").pop() : handler;
    const { ast, source, comments } = parseFile(controllerFile);
    const located = findHandlerFunctionNode(ast, methodName);
    const fromComment = located ? describeFromLeadingComment(comments, located.containerNode, source) : null;
    return fromComment || readablePhraseFromHandler(handler) || handler;
}

module.exports = { discoverCapabilities, discoverAbout };

// Standalone debugging: `node discover_capabilities.js "RunsController.listRuns"`.
if (require.main === module) {
    const { discoverRoutes } = require("./discover_routes.js");
    const handler = process.argv[2];
    const route = discoverRoutes().find((r) => r.method === "get" && r.handler === handler);
    if (!route) {
        process.stdout.write(JSON.stringify({ ok: false, error: `no GET route for handler ${handler}` }));
    } else {
        try {
            process.stdout.write(JSON.stringify({ ok: true, capabilities: discoverCapabilities(route) }));
        } catch (err) {
            process.stdout.write(JSON.stringify({ ok: false, error: err.stack }));
        }
    }
}
