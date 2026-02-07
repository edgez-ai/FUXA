/**
 * Lwm2mRestClient – low-level REST wrapper for the wakaama LwM2M server API.
 *
 * Direct JavaScript port of edge-device-sdk/python/core/i2c_client.py::Lwm2mRestClient.
 * All I/O is async (Promise-based) via axios.
 */
'use strict';
const axios = require('axios');

/**
 * Decode a value from the wakaama REST API response.
 * Handles Leshan-like JSON, SenML, base64, raw text, etc.
 */
function decodeValue(payload) {
    if (payload === null || payload === undefined) return payload;
    if (typeof payload !== 'object') return payload;
    if (Array.isArray(payload)) return payload;

    if ('content' in payload && !('value' in payload)) {
        var val = payload.content;
        if (typeof val === 'string') {
            try { return Buffer.from(val, 'base64'); } catch (_) { return val; }
        }
        return val;
    }
    if ('value' in payload) {
        var v = payload.value;
        if (typeof v === 'string') {
            try { return Buffer.from(v, 'base64'); } catch (_) { return v; }
        }
        return v;
    }
    if ('values' in payload) return payload.values;
    return payload;
}

/**
 * Extract bytes from a SenML-style response { "vd": "<base64>" }.
 */
function extractSenmlBytes(payload) {
    if (Array.isArray(payload) && payload.length > 0) {
        return extractSenmlBytes(payload[0]);
    }
    if (payload === null || typeof payload !== 'object') return null;
    var val = null;
    if ('vd' in payload) {
        val = payload.vd;
    } else if ('data' in payload) {
        val = payload.data;
    } else {
        return null;
    }
    if (val === null || val === undefined) return Buffer.alloc(0);
    if (typeof val === 'string') {
        if (val === '') return Buffer.alloc(0);
        try { return Buffer.from(val, 'base64'); } catch (_) { return null; }
    }
    if (Buffer.isBuffer(val)) return val;
    return null;
}

/**
 * Extract raw bytes from any REST response (used by session read()).
 */
function extractBytesPayload(data) {
    if (Buffer.isBuffer(data)) {
        // If it looks like JSON, try to parse
        if (data.length > 0 && (data[0] === 0x7b || data[0] === 0x5b)) { // '{' or '['
            try {
                var parsed = JSON.parse(data.toString('utf8'));
                var sb = extractSenmlBytes(parsed);
                if (sb !== null) return sb;
                var dv = decodeValue(parsed);
                if (Buffer.isBuffer(dv)) return dv;
                if (typeof dv === 'string') {
                    try { return Buffer.from(dv, 'base64'); } catch (_) { return Buffer.from(dv); }
                }
            } catch (_) {
                return Buffer.alloc(0);
            }
        }
        return data;
    }
    if (typeof data === 'string') {
        if (data.startsWith('{') || data.startsWith('[')) {
            try {
                var p = JSON.parse(data);
                var sb2 = extractSenmlBytes(p);
                if (sb2 !== null) return sb2;
            } catch (_) { /* fall through */ }
        }
        try { return Buffer.from(data, 'base64'); } catch (_) { return Buffer.from(data); }
    }
    if (data !== null && typeof data === 'object') {
        var sb3 = extractSenmlBytes(data);
        if (sb3 !== null) return sb3;
        var val = ('value' in data) ? data.value : (data.content || data.bv || null);
        if (typeof val === 'string') {
            try { return Buffer.from(val, 'base64'); } catch (_) { return Buffer.from(val); }
        }
        if (Buffer.isBuffer(val)) return val;
    }
    return Buffer.alloc(0);
}

/**
 * @param {object} config  { baseUrl: string, timeout: number }
 */
function Lwm2mRestClient(config) {
    this.baseUrl = (config.baseUrl || 'http://localhost:8080').replace(/\/+$/, '');
    this.timeout = config.timeout || 5000;
}

Lwm2mRestClient.prototype._url = function (path) {
    return this.baseUrl + path;
};

/**
 * GET /api/clients → array of endpoint names.
 */
Lwm2mRestClient.prototype.listClients = async function () {
    var res = await axios.get(this._url('/api/clients'), { timeout: this.timeout });
    var data = res.data || [];
    return data.map(function (item) {
        return item.endpoint || item.name || item.id;
    }).filter(Boolean);
};

/**
 * Read a single LwM2M resource.
 * @returns {Promise<any>}
 */
Lwm2mRestClient.prototype.readResource = async function (endpoint, obj, inst, res, headers) {
    var url = this._url('/api/clients/' + endpoint + '/' + obj + '/' + inst + '/' + res);
    var resp = await axios.get(url, {
        timeout: this.timeout,
        headers: headers || {},
        responseType: (headers && headers['Accept'] === 'application/octet-stream') ? 'arraybuffer' : 'json'
    });
    var ct = (resp.headers['content-type'] || '');
    if (ct.indexOf('octet-stream') >= 0) {
        return Buffer.isBuffer(resp.data) ? resp.data : Buffer.from(resp.data);
    }
    try {
        var raw = (typeof resp.data === 'string') ? JSON.parse(resp.data) : resp.data;
        var val = decodeValue(raw);
        if (val === null && resp.data) return resp.data;
        return val;
    } catch (_) {
        return resp.data;
    }
};

/**
 * Write a value to a single LwM2M resource.
 */
Lwm2mRestClient.prototype.writeResource = async function (endpoint, obj, inst, res, value, isBytes) {
    var url = this._url('/api/clients/' + endpoint + '/' + obj + '/' + inst + '/' + res);
    var headers = { 'Content-Type': isBytes ? 'application/octet-stream' : 'text/plain' };
    var body = isBytes ? value : String(value);
    await axios.put(url, body, { timeout: this.timeout, headers: headers });
};

/**
 * Execute a resource via POST.
 */
Lwm2mRestClient.prototype.execute = async function (endpoint, obj, inst, res) {
    var url = this._url('/api/clients/' + endpoint + '/' + obj + '/' + inst + '/' + res);
    await axios.post(url, null, { timeout: this.timeout });
};

/**
 * Read raw bytes from a resource (for rx_chunk).
 * Handles the complex SenML / base64 / octet-stream extraction.
 */
Lwm2mRestClient.prototype.readBytesResource = async function (endpoint, obj, inst, res) {
    var data = await this.readResource(endpoint, obj, inst, res, { 'Accept': 'application/octet-stream' });
    return extractBytesPayload(data);
};

module.exports = {
    Lwm2mRestClient: Lwm2mRestClient,
    decodeValue: decodeValue,
    extractBytesPayload: extractBytesPayload,
    extractSenmlBytes: extractSenmlBytes
};
