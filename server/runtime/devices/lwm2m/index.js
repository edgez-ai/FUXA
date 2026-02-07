/**
 * 'lwm2m': LwM2M device driver for FUXA.
 *
 * Drives physical sensors (ENS210, SHT3x, FlowMeter, …) connected to an
 * edge device whose I2C / UART / RS485 interfaces are exposed as LwM2M
 * objects via the wakaama server REST API.
 *
 * Architecture (mirrors the Python edge-device-sdk):
 *
 *   ┌────────────────────────────────────────────┐
 *   │  FUXA LwM2M Device Driver  (this file)     │
 *   │  ┌──────────────────────────────────────┐   │
 *   │  │  Sensor Driver  (drivers.js)         │   │
 *   │  │  ┌──────────────────────────────┐    │   │
 *   │  │  │  Session  (sessions.js)      │    │   │
 *   │  │  │  ┌──────────────────────┐    │    │   │
 *   │  │  │  │  REST client         │    │    │   │
 *   │  │  │  │  (lwm2m-rest-client) │    │    │   │
 *   │  │  │  └──────────────────────┘    │    │   │
 *   │  │  └──────────────────────────────┘    │   │
 *   │  └──────────────────────────────────────┘   │
 *   └────────────────────────────────────────────┘
 *                        │
 *                        ▼
 *            wakaama REST API (HTTP)
 *                        │
 *                        ▼
 *              Edge device (CoAP/LwM2M)
 *
 * Device property (configured in FUXA UI):
 *   address     – wakaama REST API base URL    (e.g. http://192.168.10.177:8080)
 *   endpoint    – LwM2M client endpoint name   (e.g. B43A45A45A08)
 *   interface   – "i2c" | "rs485" | "uart"
 *   driver      – "ens210" | "sht3x" | "flow_meter" | "raw"
 *   instance    – LwM2M object instance (default 0)
 *
 *   Interface-specific:
 *     I2C   → i2cAddress  (e.g. 0x43)
 *     RS485 → baudrate, txPin, rxPin, modbusUnitId
 *     UART  → baudrate, txPin, rxPin
 *
 *   Driver-specific (optional overrides):
 *     flow_meter → flowScale, volumeScale, registerAddress, registerCount, timeoutMs
 *     sht3x      → repeatability ("high"/"med"/"low")
 *     ens210     → delayMs
 *
 * Tag address convention:
 *   For sensor drivers the address is the reading key, e.g.
 *     "temperature_c", "humidity_rh", "flow_rate", "total_volume"
 *   For "raw" driver the address is a LwM2M resource path, e.g.
 *     "/3303/0/5700"
 */
'use strict';
var axios = require('axios');
var utils = require('../../utils');
var deviceUtils = require('../device-utils');

var { Lwm2mRestClient } = require('./lwm2m-rest-client');
var { I2CSession, UartSession, RS485_OBJECT_ID, UART_OBJECT_ID, RS485_RESOURCES, UART_RESOURCES } = require('./sessions');
var drivers = require('./drivers');

function LWM2Mclient(_data, _logger, _events, _runtime) {
    var self = this;
    var runtime = _runtime;
    var data = JSON.parse(JSON.stringify(_data));
    var logger = _logger;
    var working = false;
    var connected = false;
    var events = _events;
    var lastStatus = '';
    var varsValue = {};           // { tagId: { id, value, type, daq, changed, timestamp } }
    var tagsMap = {};             // { address: [tag, …] }
    var overloading = 0;
    var lastTimestampValue;
    var lastTimestampRequest;

    // Connection & session state
    var restClient = null;        // Lwm2mRestClient
    var session = null;           // I2CSession or UartSession
    var sessionOpened = false;
    var driverName = 'raw';       // selected sensor driver
    var interfaceType = 'i2c';    // i2c | rs485 | uart
    var sseSource = null;

    // =========================================================================
    //  FUXA device interface
    // =========================================================================

    /**
     * Connect: create REST client, open the session on the edge device.
     */
    this.connect = function () {
        return new Promise(async function (resolve, reject) {
            if (!_parseProperty()) {
                logger.error(`'${data.name}' missing connection data!`);
                connected = false;
                _emitStatus('connect-failed');
                _clearVarsValue();
                return reject('Missing connection data');
            }
            if (!_checkWorking(true)) return reject('Device busy');
            logger.info(`'${data.name}' connecting to ${restClient.baseUrl} ep=${data.property.endpoint} iface=${interfaceType} driver=${driverName}`, true);
            _clearVarsValue();

            try {
                // 1. Verify the wakaama server is reachable
                var clients = await restClient.listClients();
                var ep = data.property.endpoint;
                var found = clients.indexOf(ep) >= 0;
                if (found) {
                    logger.info(`'${data.name}' endpoint '${ep}' registered`);
                } else {
                    logger.warn(`'${data.name}' endpoint '${ep}' NOT registered yet (${clients.length} clients)`);
                }

                // 2. Create and open the session
                session = _createSession();
                await _openSession();
                sessionOpened = true;

                connected = true;
                lastTimestampRequest = Date.now();
                _emitStatus('connect-ok');
                _connectSSE();
                _checkWorking(false);
                resolve();
            } catch (err) {
                logger.error(`'${data.name}' connect error: ${err}`);
                connected = false;
                _emitStatus('connect-error');
                _clearVarsValue();
                _checkWorking(false);
                reject(err);
            }
        });
    };

    /**
     * Disconnect: close session, tear down SSE.
     */
    this.disconnect = function () {
        return new Promise(async function (resolve) {
            _checkWorking(false);
            _disconnectSSE();
            if (session && sessionOpened) {
                try { await session.close(); } catch (_) { /* ignore */ }
                sessionOpened = false;
            }
            logger.info(`'${data.name}' disconnected`, true);
            connected = false;
            _emitStatus('connect-off');
            _clearVarsValue();
            resolve();
        });
    };

    /**
     * Poll: run the selected sensor driver and update tag values.
     */
    this.polling = async function () {
        if (!_checkWorking(true)) { _emitStatus('connect-busy'); return; }
        var dt = Date.now();
        if (lastTimestampRequest && (lastTimestampRequest + (data.polling * 3)) < dt) {
            _emitStatus('connect-error');
            _checkWorking(false);
            return;
        }
        try {
            var readings = await _readDriver();
            lastTimestampRequest = Date.now();
            if (readings) {
                await _applyReadings(readings);
            }
            if (lastStatus !== 'connect-ok') _emitStatus('connect-ok');
            _checkWorking(false);
        } catch (err) {
            logger.error(`'${data.name}' polling error: ${err}`);
            _checkWorking(false);
        }
    };

    this.isConnected = function () { return connected; };

    this.lastReadTimestamp = function () { return lastTimestampValue; };

    /**
     * Load tag configuration.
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
                if (!tagsMap[address]) tagsMap[address] = [tag];
                else tagsMap[address].push(tag);
            }
            _parseProperty();
            logger.info(`'${data.name}' data loaded (${count} tags)`, true);
        } catch (err) {
            logger.error(`'${data.name}' load error: ${err}`);
        }
    };

    this.getValue = function (id) {
        if (varsValue[id]) return { id: id, value: varsValue[id].value, ts: lastTimestampValue };
        return null;
    };

    this.getValues = function () { return varsValue; };

    /**
     * Write a value to a device resource.
     * For "raw" driver: tag address = LwM2M path  → REST PUT.
     * For sensor drivers: typically read-only.
     */
    this.setValue = async function (tagId, value) {
        if (!data.tags[tagId]) {
            logger.error(`'${data.name}' setValue: unknown tag ${tagId}`);
            return false;
        }
        var tag = data.tags[tagId];
        var address = tag.address || tag.id;
        try {
            value = _parseValue(tag.type, value);
            value = await deviceUtils.tagRawCalculator(value, tag, runtime);
            if (driverName === 'raw') {
                var parts = address.replace(/^\//, '').split('/');
                if (parts.length >= 3) {
                    await restClient.writeResource(data.property.endpoint,
                        parseInt(parts[0]), parseInt(parts[1]), parseInt(parts[2]),
                        value, false);
                }
            }
            logger.info(`'${data.name}' setValue '${tag.name}' = ${value}`, true, true);
            return true;
        } catch (err) {
            logger.error(`'${data.name}' setValue error: ${err}`);
            return false;
        }
    };

    this.getStatus = function () { return lastStatus; };

    this.getTagProperty = function (id) {
        if (data.tags[id]) return { id: id, name: data.tags[id].name, type: data.tags[id].type, format: data.tags[id].format };
        return null;
    };

    this.getTagsProperty = function () {
        return new Promise(function (resolve, reject) {
            try { resolve({ tags: Object.values(tagsMap) }); } catch (err) { reject(err); }
        });
    };

    /**
     * Browse: return suggested tag addresses for the selected driver.
     */
    this.browse = function (node, callback) {
        return new Promise(function (resolve, reject) {
            if (!connected) return reject('Not connected');
            var result = [];
            if (driverName === 'ens210') {
                result = [
                    { id: 'temperature_c', name: 'Temperature (°C)', type: 'number' },
                    { id: 'humidity_rh', name: 'Humidity (%RH)', type: 'number' }
                ];
            } else if (driverName === 'sht3x') {
                result = [
                    { id: 'temperature_c', name: 'Temperature (°C)', type: 'number' },
                    { id: 'humidity_rh', name: 'Humidity (%RH)', type: 'number' }
                ];
            } else if (driverName === 'flow_meter') {
                result = [
                    { id: 'flow_rate', name: 'Flow Rate', type: 'number' },
                    { id: 'total_volume', name: 'Total Volume', type: 'number' }
                ];
            } else {
                // raw: browse the client's object tree
                var url = restClient.baseUrl + '/api/clients/' + data.property.endpoint;
                axios.get(url, { timeout: 10000 }).then(function (res) {
                    var cd = res.data;
                    if (cd && cd.objectLinks) {
                        var links = (typeof cd.objectLinks === 'string')
                            ? cd.objectLinks.split(',').map(function (l) { return l.trim().replace(/[<>]/g, ''); })
                            : cd.objectLinks;
                        var seen = {};
                        links.forEach(function (link) {
                            var parts = link.replace(/^\//, '').split('/');
                            var id = '/' + parts.join('/');
                            if (!seen[id]) {
                                seen[id] = true;
                                result.push({ id: id, name: link, type: 'number' });
                            }
                        });
                    }
                    resolve(result);
                }).catch(reject);
                return;
            }
            resolve(result);
        });
    };

    this.bindAddDaq = function (fnc) { self.addDaq = fnc; };
    this.addDaq = null;

    this.getTagDaqSettings = function (tagId) {
        return data.tags[tagId] ? data.tags[tagId].daq : null;
    };

    this.setTagDaqSettings = function (tagId, settings) {
        if (data.tags[tagId]) utils.mergeObjectsValues(data.tags[tagId].daq, settings);
    };

    // =========================================================================
    //  Internal: property parsing
    // =========================================================================

    function _parseProperty() {
        if (!data.property) return false;
        var p = data.property;
        if (!p.address || !p.endpoint) return false;

        var baseUrl = p.address.replace(/\/+$/, '');
        restClient = new Lwm2mRestClient({ baseUrl: baseUrl, timeout: (p.timeout || 10) * 1000 });

        interfaceType = (p.interface || p.iface || 'i2c').toLowerCase();
        driverName = (p.driver || 'raw').toLowerCase();
        return true;
    }

    // =========================================================================
    //  Internal: session creation & opening
    // =========================================================================

    function _createSession() {
        var ep = data.property.endpoint;
        var inst = parseInt(data.property.instance) || 0;
        if (interfaceType === 'i2c') {
            return new I2CSession(restClient, ep, inst, logger);
        } else if (interfaceType === 'rs485') {
            return new UartSession(restClient, ep, inst, {
                objectId: RS485_OBJECT_ID,
                resources: RS485_RESOURCES,
                logger: logger
            });
        } else if (interfaceType === 'uart') {
            return new UartSession(restClient, ep, inst, {
                objectId: UART_OBJECT_ID,
                resources: UART_RESOURCES,
                logger: logger
            });
        }
        // fallback
        return new I2CSession(restClient, ep, inst, logger);
    }

    async function _openSession() {
        var p = data.property;
        if (interfaceType === 'i2c') {
            var addr = parseInt(p.i2cAddress || p.i2c_address) || 0x43;
            await session.open(addr);
        } else {
            // rs485 or uart
            await session.open({
                baudrate: parseInt(p.baudrate) || 9600,
                txPin: p.txPin !== undefined ? parseInt(p.txPin) : undefined,
                rxPin: p.rxPin !== undefined ? parseInt(p.rxPin) : undefined,
                rxSize: parseInt(p.rxSize) || 1024,
                modbusUnitId: parseInt(p.modbusUnitId) || 1,
                mode: parseInt(p.mode) || 0
            });
        }
    }

    // =========================================================================
    //  Internal: driver execution
    // =========================================================================

    /**
     * Run the selected sensor driver, return { key: value, … }.
     */
    async function _readDriver() {
        var p = data.property;
        switch (driverName) {
            case 'ens210':
                return await drivers.readENS210(session, parseInt(p.delayMs) || 150);

            case 'sht3x':
                return await drivers.readSHT3x(session, p.repeatability || 'high', parseInt(p.delayMs));

            case 'flow_meter':
                return await drivers.readFlowMeter(session, {
                    unitId: parseInt(p.modbusUnitId) || 1,
                    registerAddress: parseInt(p.registerAddress) || 0,
                    registerCount: parseInt(p.registerCount) || 4,
                    flowScale: parseFloat(p.flowScale) || 100000.0,
                    volumeScale: parseFloat(p.volumeScale) || 10000.0,
                    timeoutMs: parseInt(p.timeoutMs) || 1000
                });

            case 'raw':
            default:
                return await _readRaw();
        }
    }

    /**
     * "raw" driver – read each tag address as a direct LwM2M resource path.
     */
    async function _readRaw() {
        var result = {};
        var addresses = Object.keys(tagsMap);
        var promises = addresses.map(function (addr) {
            var parts = addr.replace(/^\//, '').split('/');
            if (parts.length < 3) return Promise.resolve({ addr: addr, value: null });
            return restClient.readResource(data.property.endpoint, parseInt(parts[0]), parseInt(parts[1]), parseInt(parts[2]))
                .then(function (val) { return { addr: addr, value: _extractSimpleValue(val) }; })
                .catch(function () { return { addr: addr, value: null }; });
        });
        var results = await Promise.all(promises);
        results.forEach(function (r) { result[r.addr] = r.value; });
        return result;
    }

    /**
     * Extract a scalar value from varied API response formats.
     */
    function _extractSimpleValue(payload) {
        if (payload === null || payload === undefined) return null;
        if (typeof payload !== 'object') return payload;
        if (Buffer.isBuffer(payload)) return payload.toString();
        if (Array.isArray(payload) && payload.length > 0) {
            var item = payload[0];
            if ('v' in item) return item.v;
            if ('vb' in item) return item.vb;
            if ('vs' in item) return item.vs;
        }
        if ('value' in payload) return payload.value;
        if ('content' in payload) return payload.content;
        return null;
    }

    // =========================================================================
    //  Internal: apply readings to tags
    // =========================================================================

    async function _applyReadings(readings) {
        var timestamp = Date.now();
        var changed = {};
        for (var key in readings) {
            var tags = tagsMap[key];
            if (!tags) continue;
            var newValue = readings[key];
            for (var i = 0; i < tags.length; i++) {
                var tag = tags[i];
                var id = tag.id;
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
                if (self.addDaq && deviceUtils.tagDaqToSave(entry, timestamp)) {
                    changed[id] = entry;
                }
                entry.changed = false;
                varsValue[id] = entry;
            }
        }
        lastTimestampValue = timestamp;
        _emitValues(varsValue);
        if (self.addDaq && !utils.isEmptyObject(changed)) {
            self.addDaq(changed, data.name, data.id);
        }
    }

    // =========================================================================
    //  Internal: SSE for real-time notifications
    // =========================================================================

    function _connectSSE() {
        _disconnectSSE();
        try {
            var EventSource = require('eventsource');
            var sseUrl = restClient.baseUrl + '/api/event';
            sseSource = new EventSource(sseUrl);
            sseSource.addEventListener('NOTIFICATION', function (e) {
                try { _handleNotification(JSON.parse(e.data)); } catch (_) { }
            });
            sseSource.addEventListener('REGISTRATION', function (e) {
                logger.info(`'${data.name}' SSE: registration – ${e.data}`, true);
            });
            sseSource.addEventListener('DEREGISTRATION', function (e) {
                logger.warn(`'${data.name}' SSE: deregistration – ${e.data}`, true);
            });
            sseSource.onerror = function () {
                logger.warn(`'${data.name}' SSE connection error, will auto-reconnect`, true);
            };
            logger.info(`'${data.name}' SSE connected to ${sseUrl}`, true);
        } catch (_) {
            logger.warn(`'${data.name}' SSE not available (install "eventsource" package)`);
        }
    }

    function _disconnectSSE() {
        if (sseSource) { sseSource.close(); sseSource = null; }
    }

    function _handleNotification(notification) {
        if (!notification || notification.ep !== data.property.endpoint) return;
        var path = notification.res;
        if (!path) return;
        var value = null;
        if (notification.val) {
            value = notification.val.value;
            if (value === undefined) value = notification.val.content;
        }
        if (value === undefined || value === null) return;
        var tags = tagsMap[path];
        if (!tags) return;
        var timestamp = Date.now();
        for (var i = 0; i < tags.length; i++) {
            var tag = tags[i];
            varsValue[tag.id] = {
                id: tag.id, value: value, type: tag.type,
                daq: tag.daq, changed: true, timestamp: timestamp
            };
        }
        lastTimestampValue = timestamp;
        lastTimestampRequest = timestamp;
        _emitValues(varsValue);
    }

    // =========================================================================
    //  Internal: helpers
    // =========================================================================

    function _clearVarsValue() {
        for (var id in varsValue) varsValue[id].value = null;
        _emitValues(varsValue);
    }

    function _emitStatus(status) {
        lastStatus = status;
        events.emit('device-status:changed', { id: data.id, status: status });
    }

    function _emitValues(values) {
        events.emit('device-value:changed', { id: data.id, values: values });
    }

    function _checkWorking(check) {
        if (check && working) {
            overloading++;
            logger.warn(`'${data.name}' working overload! ${overloading}`);
            if (overloading >= 3) connected = false;
            else return false;
        }
        working = check;
        overloading = 0;
        return true;
    }

    function _parseValue(type, value) {
        if (type === 'number') return parseFloat(value);
        if (type === 'boolean') {
            if (typeof value === 'string') return value.toLowerCase() === 'true' || value === '1';
            return Boolean(value);
        }
        if (type === 'string') return String(value);
        var val = parseFloat(value);
        if (Number.isNaN(val)) { val = Number(value); if (Number.isNaN(val)) val = value; }
        else val = parseFloat(val.toFixed(5));
        return val;
    }
}

module.exports = {
    init: function (settings) { },
    create: function (data, logger, events, runtime) {
        return new LWM2Mclient(data, logger, events, runtime);
    }
};
