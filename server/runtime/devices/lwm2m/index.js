/**
 * 'lwm2m': LwM2M client driver communicating with wakaama REST API server.
 *
 * Mirrors the Python edge-device-sdk drivers (flow_meter, sht3x, etc.)
 * by wrapping the wakaama REST API in the FUXA device driver interface.
 *
 * Device property:
 *   address    – base URL of the wakaama REST API  (e.g. http://192.168.10.177:8080)
 *   endpoint   – LwM2M client endpoint name        (e.g. B43A45A45A08)
 *
 * Tag address convention: "/{objectId}/{instanceId}/{resourceId}"
 *   e.g. "/3303/0/5700"  (Temperature sensor, instance 0, resource "Sensor Value")
 */
'use strict';
const axios = require('axios');
const EventSource = require('eventsource');
const utils = require('../../utils');
const deviceUtils = require('../device-utils');

function LWM2Mclient(_data, _logger, _events, _runtime) {
    var runtime = _runtime;
    var data = JSON.parse(JSON.stringify(_data));   // Current Device data { id, name, tags, enabled, ... }
    var logger = _logger;
    var working = false;
    var connected = false;
    var events = _events;
    var lastStatus = '';
    var varsValue = {};                 // Tag values: { id: { id, value, type, ... } }
    var tagsMap = {};                   // Map of tag address -> [tag] for polling lookups
    var overloading = 0;
    var lastTimestampValue;
    var lastTimestampRequest;

    var baseUrl = '';                   // e.g. http://192.168.10.177:8080
    var endpoint = '';                  // LwM2M client endpoint name
    var sseSource = null;              // EventSource for SSE observation notifications
    var sseReconnectTimer = null;

    /**
     * Connect to the wakaama REST API server.
     * Validates connectivity by hitting GET /api/clients and checking
     * the configured endpoint is registered.
     */
    this.connect = function () {
        return new Promise(function (resolve, reject) {
            if (!_checkConnection()) {
                logger.error(`'${data.name}' missing connection data (address / endpoint)!`);
                connected = false;
                _emitStatus('connect-failed');
                _clearVarsValue();
                return reject('Missing connection data');
            }
            if (!_checkWorking(true)) {
                return reject('Device busy');
            }
            logger.info(`'${data.name}' try to connect ${baseUrl} endpoint=${endpoint}`, true);
            _clearVarsValue();

            // Verify the wakaama server is reachable and the endpoint is registered
            axios.get(`${baseUrl}/api/clients`, { timeout: 5000 })
                .then(function (res) {
                    var clients = res.data || [];
                    var found = clients.find(function (c) {
                        return c.endpoint === endpoint || c.name === endpoint;
                    });
                    if (found) {
                        logger.info(`'${data.name}' connected, endpoint '${endpoint}' found`);
                    } else {
                        logger.warn(`'${data.name}' connected to server but endpoint '${endpoint}' not yet registered`);
                    }
                    connected = true;
                    lastTimestampRequest = Date.now();
                    _emitStatus('connect-ok');
                    _connectSSE();
                    _checkWorking(false);
                    resolve();
                })
                .catch(function (err) {
                    logger.error(`'${data.name}' connect error: ${err}`);
                    connected = false;
                    _emitStatus('connect-error');
                    _clearVarsValue();
                    _checkWorking(false);
                    reject(err);
                });
        });
    };

    /**
     * Disconnect from the wakaama REST API.
     */
    this.disconnect = function () {
        return new Promise(function (resolve, reject) {
            _checkWorking(false);
            _disconnectSSE();
            logger.info(`'${data.name}' disconnected!`, true);
            connected = false;
            _emitStatus('connect-off');
            _clearVarsValue();
            resolve();
        });
    };

    /**
     * Poll all configured tags by reading their resources via REST API.
     * Each tag address is "/{objectId}/{instanceId}/{resourceId}".
     */
    this.polling = async function () {
        if (!_checkWorking(true)) {
            _emitStatus('connect-busy');
            return;
        }
        var dt = Date.now();
        if (lastTimestampRequest && (lastTimestampRequest + (data.polling * 3)) < dt) {
            _emitStatus('connect-error');
            _checkWorking(false);
            return;
        }
        try {
            var changed = {};
            var addresses = Object.keys(tagsMap);
            // Read all tag addresses in parallel (batched)
            var promises = addresses.map(function (addr) {
                return _readResource(addr).then(function (value) {
                    return { addr: addr, value: value };
                }).catch(function (err) {
                    logger.warn(`'${data.name}' read ${addr} error: ${err}`);
                    return { addr: addr, value: null };
                });
            });

            var results = await Promise.all(promises);
            lastTimestampRequest = Date.now();
            var timestamp = Date.now();

            for (var i = 0; i < results.length; i++) {
                var result = results[i];
                var tags = tagsMap[result.addr];
                if (!tags) continue;
                for (var j = 0; j < tags.length; j++) {
                    var tag = tags[j];
                    var id = tag.id;
                    var newValue = result.value;
                    var oldValue = varsValue[id] ? varsValue[id].value : null;
                    var wasChanged = oldValue !== newValue;
                    if (!utils.isNullOrUndefined(newValue)) {
                        newValue = await deviceUtils.tagValueCompose(newValue, oldValue, tag, runtime);
                    }
                    var entry = {
                        id: id,
                        value: newValue,
                        type: tag.type,
                        daq: tag.daq,
                        changed: wasChanged,
                        timestamp: timestamp,
                        tagref: tag
                    };
                    if (this.addDaq && deviceUtils.tagDaqToSave(entry, timestamp)) {
                        changed[id] = entry;
                    }
                    entry.changed = false;
                    varsValue[id] = entry;
                }
            }

            lastTimestampValue = Date.now();
            _emitValues(varsValue);
            if (this.addDaq && !utils.isEmptyObject(changed)) {
                this.addDaq(changed, data.name, data.id);
            }
            if (lastStatus !== 'connect-ok') {
                _emitStatus('connect-ok');
            }
            _checkWorking(false);
        } catch (err) {
            logger.error(`'${data.name}' polling error: ${err}`);
            _checkWorking(false);
        }
    };

    /**
     * Return connection status.
     */
    this.isConnected = function () {
        return connected;
    };

    /**
     * Return the last read timestamp.
     */
    this.lastReadTimestamp = function () {
        return lastTimestampValue;
    };

    /**
     * Load tags configuration.
     */
    this.load = function (_data) {
        varsValue = {};
        data = JSON.parse(JSON.stringify(_data));
        try {
            tagsMap = {};
            var count = Object.keys(data.tags).length;
            for (var id in data.tags) {
                var tag = data.tags[id];
                var address = tag.address || tag.id;
                if (!tagsMap[address]) {
                    tagsMap[address] = [tag];
                } else {
                    tagsMap[address].push(tag);
                }
            }
            _checkConnection();
            logger.info(`'${data.name}' data loaded (${count})`, true);
        } catch (err) {
            logger.error(`'${data.name}' load error: ${err}`);
        }
    };

    /**
     * Return single tag value { id, value, ts }.
     */
    this.getValue = function (id) {
        if (varsValue[id]) {
            return { id: id, value: varsValue[id].value, ts: lastTimestampValue };
        }
        return null;
    };

    /**
     * Return all tag values.
     */
    this.getValues = function () {
        return varsValue;
    };

    /**
     * Write a value to an LwM2M resource via PUT.
     */
    this.setValue = async function (tagId, value) {
        if (!data.tags[tagId]) {
            logger.error(`'${data.name}' setValue: tag ${tagId} not found`);
            return false;
        }
        var tag = data.tags[tagId];
        var address = tag.address || tag.id;
        try {
            value = _parseValue(tag.type, value);
            value = await deviceUtils.tagRawCalculator(value, tag, runtime);
            await _writeResource(address, value, tag.type);
            logger.info(`'${data.name}' setValue '${tag.name}' = ${value}`, true, true);
            return true;
        } catch (err) {
            logger.error(`'${data.name}' setValue '${tag.name}' error: ${err}`);
            return false;
        }
    };

    /**
     * Return connection status string.
     */
    this.getStatus = function () {
        return lastStatus;
    };

    /**
     * Return tag property.
     */
    this.getTagProperty = function (id) {
        if (data.tags[id]) {
            return { id: id, name: data.tags[id].name, type: data.tags[id].type, format: data.tags[id].format };
        }
        return null;
    };

    /**
     * Return all tags' properties (for device browser / tags result).
     */
    this.getTagsProperty = function () {
        return new Promise(function (resolve, reject) {
            try {
                resolve({ tags: Object.values(tagsMap) });
            } catch (err) {
                reject(err);
            }
        });
    };

    /**
     * Browse the LwM2M client's object tree.
     * Returns the objects/instances/resources as a tree for the FUXA device browser.
     */
    this.browse = function (node, callback) {
        return new Promise(function (resolve, reject) {
            if (!connected) {
                return reject('Not connected');
            }
            // Root level: list objects from the client registration
            var url = `${baseUrl}/api/clients/${endpoint}`;
            axios.get(url, { timeout: 10000 })
                .then(function (res) {
                    var clientData = res.data;
                    var result = [];
                    if (clientData && clientData.objectLinks) {
                        // Parse object links like </1/0>,</3/0>,</3303/0>
                        var links = clientData.objectLinks;
                        if (typeof links === 'string') {
                            links = links.split(',').map(function (l) {
                                return l.trim().replace(/[<>]/g, '');
                            });
                        }
                        // Build unique object/instance tree
                        var seen = {};
                        links.forEach(function (link) {
                            var parts = link.replace(/^\//, '').split('/');
                            var id = '/' + parts.join('/');
                            if (!seen[id]) {
                                seen[id] = true;
                                result.push({
                                    id: id,
                                    name: link,
                                    type: parts.length >= 3 ? 'resource' : (parts.length === 2 ? 'instance' : 'object'),
                                    children: parts.length < 3
                                });
                            }
                        });
                    }
                    resolve(result);
                })
                .catch(function (err) {
                    reject(err);
                });
        });
    };

    /**
     * Bind DAQ store function.
     */
    this.bindAddDaq = function (fnc) {
        this.addDaq = fnc;
    };
    this.addDaq = null;

    /**
     * Get Tag DAQ settings.
     */
    this.getTagDaqSettings = function (tagId) {
        return data.tags[tagId] ? data.tags[tagId].daq : null;
    };

    /**
     * Set Tag DAQ settings.
     */
    this.setTagDaqSettings = function (tagId, settings) {
        if (data.tags[tagId]) {
            utils.mergeObjectsValues(data.tags[tagId].daq, settings);
        }
    };

    // =========================================================================
    //  Internal helpers
    // =========================================================================

    /**
     * Check/parse device property for baseUrl and endpoint.
     */
    function _checkConnection() {
        if (data.property) {
            baseUrl = (data.property.address || '').replace(/\/+$/, '');
            endpoint = data.property.endpoint || data.property.options || '';
        }
        return baseUrl && endpoint;
    }

    /**
     * Read a single LwM2M resource value from the REST API.
     * @param {string} path - e.g. "/3303/0/5700"
     * @returns {Promise<any>} resolved value (number, string, boolean, etc.)
     */
    function _readResource(path) {
        var parts = path.replace(/^\//, '').split('/');
        if (parts.length < 3) {
            return Promise.reject('Invalid resource path: ' + path);
        }
        var url = `${baseUrl}/api/clients/${endpoint}/${parts[0]}/${parts[1]}/${parts[2]}`;
        return axios.get(url, { timeout: 10000 })
            .then(function (res) {
                lastTimestampRequest = Date.now();
                return _extractValue(res.data);
            });
    }

    /**
     * Write a value to an LwM2M resource.
     * Uses the same JSON body format as the wakaama REST API:
     *   { "id": <resourceId>, "kind": "singleResource", "value": <val>, "type": "<type>" }
     */
    function _writeResource(path, value, type) {
        var parts = path.replace(/^\//, '').split('/');
        if (parts.length < 3) {
            return Promise.reject('Invalid resource path: ' + path);
        }
        var resourceId = parseInt(parts[2]);
        var lwm2mType = _toLwm2mType(type);
        var url = `${baseUrl}/api/clients/${endpoint}/${parts[0]}/${parts[1]}/${parts[2]}`;
        var body = {
            id: resourceId,
            kind: 'singleResource',
            value: value,
            type: lwm2mType
        };
        return axios.put(url, body, {
            timeout: 10000,
            headers: { 'Content-Type': 'application/json' }
        }).then(function (res) {
            lastTimestampRequest = Date.now();
            return res.data;
        });
    }

    /**
     * Extract a usable value from the wakaama REST API response.
     * The response may be SenML JSON, a Leshan-like node, or raw JSON.
     */
    function _extractValue(payload) {
        if (payload === null || payload === undefined) return null;

        // Leshan-like node: { kind: "singleResource", value: ... }
        if (typeof payload === 'object' && !Array.isArray(payload)) {
            if ('value' in payload) return payload.value;
            if ('content' in payload) {
                var content = payload.content;
                if (typeof content === 'object' && 'value' in content) return content.value;
                return content;
            }
        }
        // SenML array: [{ "bn": "/3303/0/5700", "v": 23.5 }]
        if (Array.isArray(payload) && payload.length > 0) {
            var item = payload[0];
            if ('v' in item) return item.v;
            if ('vb' in item) return item.vb;
            if ('vs' in item) return item.vs;
            if ('vd' in item) return item.vd;
        }
        // Primitive
        if (typeof payload !== 'object') return payload;
        return null;
    }

    /**
     * Map FUXA tag type to LwM2M type strings used in the REST API.
     */
    function _toLwm2mType(type) {
        switch (type) {
            case 'number': return 'float';
            case 'boolean': return 'boolean';
            case 'string': return 'string';
            default: return 'string';
        }
    }

    /**
     * Connect to the wakaama SSE event stream at GET /api/event.
     * Receives REGISTRATION, NOTIFICATION, UPDATED, DEREGISTRATION events.
     */
    function _connectSSE() {
        _disconnectSSE();
        var sseUrl = `${baseUrl}/api/event`;
        try {
            sseSource = new EventSource(sseUrl);
            sseSource.addEventListener('NOTIFICATION', function (e) {
                try {
                    _handleNotification(JSON.parse(e.data));
                } catch (err) {
                    logger.warn(`'${data.name}' SSE NOTIFICATION parse error: ${err}`);
                }
            });
            sseSource.addEventListener('REGISTRATION', function (e) {
                logger.info(`'${data.name}' SSE: client registered – ${e.data}`, true);
            });
            sseSource.addEventListener('DEREGISTRATION', function (e) {
                logger.warn(`'${data.name}' SSE: client deregistered – ${e.data}`, true);
            });
            sseSource.addEventListener('UPDATED', function (e) {
                logger.info(`'${data.name}' SSE: client updated – ${e.data}`, true);
            });
            sseSource.onerror = function (err) {
                logger.warn(`'${data.name}' SSE connection error, will reconnect`, true);
            };
            logger.info(`'${data.name}' SSE connected to ${sseUrl}`, true);
        } catch (err) {
            logger.warn(`'${data.name}' SSE connect failed: ${err}`);
        }
    }

    /**
     * Close the SSE connection.
     */
    function _disconnectSSE() {
        if (sseReconnectTimer) {
            clearTimeout(sseReconnectTimer);
            sseReconnectTimer = null;
        }
        if (sseSource) {
            sseSource.close();
            sseSource = null;
        }
    }

    /**
     * Handle an observation NOTIFICATION from SSE.
     * Expected format:
     *   { "ep": "B43A45A45A08", "kind": "single", "res": "/3303/0/5700",
     *     "val": { "kind": "singleResource", "id": 5700, "type": "FLOAT", "value": 23.5 } }
     */
    function _handleNotification(notification) {
        if (!notification || !notification.ep || notification.ep !== endpoint) return;
        var path = notification.res;
        if (!path) return;
        var value = null;
        if (notification.val) {
            value = notification.val.value;
            if (value === undefined && notification.val.content) {
                value = notification.val.content;
            }
        }
        if (value === undefined || value === null) return;

        // Update matching tags
        var tags = tagsMap[path];
        if (!tags) return;
        var timestamp = Date.now();
        for (var i = 0; i < tags.length; i++) {
            var tag = tags[i];
            var id = tag.id;
            var oldValue = varsValue[id] ? varsValue[id].value : null;
            var entry = {
                id: id,
                value: value,
                type: tag.type,
                daq: tag.daq,
                changed: oldValue !== value,
                timestamp: timestamp,
                tagref: tag
            };
            varsValue[id] = entry;
        }
        lastTimestampValue = timestamp;
        lastTimestampRequest = timestamp;
        _emitValues(varsValue);
    }

    /**
     * Clear all tag values (set to null) and emit.
     */
    function _clearVarsValue() {
        for (var id in varsValue) {
            varsValue[id].value = null;
        }
        _emitValues(varsValue);
    }

    /**
     * Emit device connection status.
     */
    function _emitStatus(status) {
        lastStatus = status;
        events.emit('device-status:changed', { id: data.id, status: status });
    }

    /**
     * Emit tag values.
     */
    function _emitValues(values) {
        events.emit('device-value:changed', { id: data.id, values: values });
    }

    /**
     * Guard against overlapping async operations.
     */
    function _checkWorking(check) {
        if (check && working) {
            overloading++;
            logger.warn(`'${data.name}' working overload! ${overloading}`);
            if (overloading >= 3) {
                connected = false;
            } else {
                return false;
            }
        }
        working = check;
        overloading = 0;
        return true;
    }

    /**
     * Parse a raw value to the expected JS type.
     */
    function _parseValue(type, value) {
        if (type === 'number') {
            return parseFloat(value);
        } else if (type === 'boolean') {
            if (typeof value === 'string') {
                return value.toLowerCase() === 'true' || value === '1';
            }
            return Boolean(value);
        } else if (type === 'string') {
            return String(value);
        } else {
            var val = parseFloat(value);
            if (Number.isNaN(val)) {
                val = Number(value);
                if (Number.isNaN(val)) {
                    val = value;
                }
            } else {
                val = parseFloat(val.toFixed(5));
            }
            return val;
        }
    }
}

module.exports = {
    init: function (settings) {
    },
    create: function (data, logger, events, runtime) {
        try {
            // eventsource is needed for SSE – graceful fallback if missing
            require('eventsource');
        } catch (e) {
            logger.warn('LwM2M driver: "eventsource" npm package not installed – SSE events will not work');
        }
        return new LWM2Mclient(data, logger, events, runtime);
    }
};
