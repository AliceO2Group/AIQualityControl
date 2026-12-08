#!/usr/bin/env node
/**
 * Bridge invoked once per call by construct_http_to_bookkeeping.py. Reads one JSON object on
 * stdin, writes one JSON object to stdout, exits.
 *
 * This runs Bookkeeping's own Joi filter schemas, imported live from the installed
 * @aliceo2/bookkeeping package -- it does not reimplement any validation rule. See
 * ../README.md for why this exists and how to keep it up to date.
 *
 * stdin:  {"mode": "validate", "resource": "runs", "filters": {...}}
 *      -> {"ok": true,  "pairs": [["filter[definitions]", "PHYSICS"], ...]}
 *       | {"ok": false, "errors": [{"path": "gaq.operator", "message": "...", "validValues": [...]}]}
 *
 *         {"mode": "describe", "resource": "runs"}
 *      -> {"ok": true, "filters": {"definitions": {"kind": "stringArray", "allowed": [...]},
 *                                  "o2start": {"kind": "object", "keys": {"from": {"kind": "date"}, ...}}, ...}}
 */

const SCHEMAS = {
    runs: require("@aliceo2/bookkeeping/lib/domain/dtos/filters/RunFilterDto.js").RunFilterDto,
    lhcFills: require("@aliceo2/bookkeeping/lib/domain/dtos/filters/LhcFillsFilterDto.js").LhcFillsFilterDto,
    logs: require("@aliceo2/bookkeeping/lib/domain/dtos/GetAllLogsDto.js").extract("query.filter"),
    dataPasses: require("./dataPassesFilterDto.js"),
};

function fail(message) {
    process.stdout.write(JSON.stringify({ ok: false, errors: [{ path: "", message }] }));
    process.exit(0);
}

function stringifyScalar(value) {
    if (value instanceof Date) return value.toISOString();
    if (typeof value === "boolean") return value ? "true" : "false";
    return String(value);
}

/** Find the describe() node for one child key of an object node -- named key, or a matching
 *  pattern (e.g. detectorsQcNotBadFraction's `_<detectorId>` keys: `pattern.schema` describes
 *  the *key* shape, `pattern.rule` describes the *value* schema for keys that match it). */
function childDescribe(objectNode, key) {
    if (objectNode.keys && objectNode.keys[key]) return objectNode.keys[key];
    for (const pattern of objectNode.patterns || []) {
        const patternRule = ((pattern.schema && pattern.schema.rules) || []).find((r) => r.name === "pattern");
        const regexStr = patternRule && patternRule.args && patternRule.args.regex;
        if (!regexStr) continue;
        const match = /^\/(.*)\/([a-z]*)$/.exec(regexStr);
        const re = match ? new RegExp(match[1], match[2]) : new RegExp(regexStr);
        if (re.test(key)) return pattern.rule;
    }
    return null;
}

function isPrimitive(v) {
    return v === null || typeof v === "string" || typeof v === "number" || typeof v === "boolean";
}

/** Flatten into [bracketKey, stringValue] pairs, using describe() to pick the wire shape
 *  (comma-joined stringArray vs. repeated array vs. nested object) per field -- never a
 *  hand-typed guess.
 *
 *  Takes both the caller's original value and Joi's validated/converted one, and at each leaf
 *  prefers the original whenever it's already a directly-encodable primitive. This matters for
 *  fields with a lossy `.custom()` transform -- e.g. lhc_fills' `runDuration`/`beamDuration`
 *  validator turns "1:00:00" into 3600 (seconds) for the *server's* internal use once the
 *  request lands there, but the wire format the server's own DTO parses is still "1:00:00"; if
 *  we encoded Joi's transformed value here we'd send a request the real server rejects. */
function encode(node, original, validated, prefix, pairs) {
    const type = node && node.type;
    if (type === "object") {
        for (const [key, validatedChild] of Object.entries(validated)) {
            const originalChild = original && typeof original === "object" ? original[key] : undefined;
            encode(childDescribe(node, key), originalChild, validatedChild, `${prefix}[${key}]`, pairs);
        }
        return;
    }
    const source = isPrimitive(original) ? original : validated;
    if (type === "stringArray") {
        const items = Array.isArray(source) ? source : String(source).split(",");
        pairs.push([prefix, items.map(stringifyScalar).join(",")]);
        return;
    }
    if (type === "array") {
        const items = Array.isArray(source) ? source : [source];
        for (const item of items) pairs.push([`${prefix}[]`, stringifyScalar(item)]);
        return;
    }
    // string, boolean, number, date, or an unrecognised/undescribed leaf -- pass through as-is.
    pairs.push([prefix, stringifyScalar(source)]);
}

/** One field's shape, recursively: nested objects describe each of their keys the same way. */
function describeField(node) {
    const out = { kind: node.type };
    const items = node.items || [];
    // For stringArray/array fields the allowed values (from `.valid(...)`) live on the `items`
    // sub-schemas, not on the field itself -- and may be spread over several of them, one per
    // value (RunFilterDto's `calibrationStatuses`).
    const allowed = (node.allow || items.flatMap((item) => item.allow || [])).filter((v) => typeof v === "string");
    if (allowed.length) out.allowed = allowed;
    else if (items.length) out.items = describeField(items[0]);
    const rules = node.rules || [];
    if (rules.some((r) => r.name === "integer")) out.integer = true;
    const patternRule = rules.find((r) => r.name === "pattern");
    if (patternRule) out.pattern = patternRule.args.regex;
    // Its error message often gives examples ('Beam type must look like "PROTON - PROTON", ...').
    const patternMessage = node.preferences && node.preferences.messages && node.preferences.messages["string.pattern.base"];
    if (patternMessage) out.pattern_message = patternMessage;
    if (node.keys) {
        out.keys = Object.fromEntries(Object.entries(node.keys).map(([key, child]) => [key, describeField(child)]));
    }
    // Keys matched by a regex rather than named (detectorsQcNotBadFraction's `_<detectorId>`).
    const patterns = (node.patterns || []).filter((p) => p.schema && p.rule);
    if (patterns.length) {
        out.patterns = patterns.map((p) => ({ key: describeField(p.schema).pattern, value: describeField(p.rule) }));
    }
    if (node.flags && node.flags.description) out.note = node.flags.description;
    return out;
}

function runValidate(resource, filters) {
    const schema = SCHEMAS[resource];
    if (!schema) return fail(`no filter schema wired up for resource ${JSON.stringify(resource)}`);

    const { error, value } = schema.validate(filters || {}, { abortEarly: false, convert: true });
    if (error) {
        const errors = error.details.map((detail) => ({
            path: detail.path.join("."),
            message: detail.message,
            validValues: detail.context && detail.context.valids ? detail.context.valids : null,
        }));
        process.stdout.write(JSON.stringify({ ok: false, errors }));
        return;
    }

    const described = schema.describe();
    const pairs = [];
    const original = filters || {};
    // Bracket-wrap the top level too ("[definitions]", "[o2start][from]", ...) so the Python
    // side can build the final wire key with a single `f"filter{key}"`, no special-casing the
    // unnested case.
    for (const [key, val] of Object.entries(value)) {
        encode(childDescribe(described, key), original[key], val, `[${key}]`, pairs);
    }
    process.stdout.write(JSON.stringify({ ok: true, pairs }));
}

function runDescribe(resource) {
    const schema = SCHEMAS[resource];
    if (!schema) return fail(`no filter schema wired up for resource ${JSON.stringify(resource)}`);
    const described = schema.describe();
    const filters = {};
    for (const [name, node] of Object.entries(described.keys || {})) {
        filters[name] = describeField(node);
    }
    process.stdout.write(JSON.stringify({ ok: true, filters }));
}

function main() {
    let raw = "";
    process.stdin.on("data", (chunk) => (raw += chunk));
    process.stdin.on("end", () => {
        let payload;
        try {
            payload = JSON.parse(raw);
        } catch (err) {
            return fail(`invalid JSON on stdin: ${err.message}`);
        }
        try {
            if (payload.mode === "describe") return runDescribe(payload.resource);
            if (payload.mode === "validate") return runValidate(payload.resource, payload.filters);
            return fail(`unknown mode ${JSON.stringify(payload.mode)}`);
        } catch (err) {
            return fail(`internal error: ${err.stack}`);
        }
    });
}

main();
