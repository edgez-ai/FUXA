/**
 * I2C and UART/RS485 session classes – stream-like interfaces over LwM2M.
 *
 * Direct JavaScript port of:
 *   edge-device-sdk/python/core/i2c_client.py  :: I2CSession
 *   edge-device-sdk/python/core/uart_client.py :: UartSession
 *
 * Each session wraps an Lwm2mRestClient and provides open/close/read/write
 * against the custom LwM2M interface objects (10251 I2C, 10252 RS485, 10253 UART).
 */
'use strict';
const { extractBytesPayload } = require('./lwm2m-rest-client');

// ----- Object & Resource IDs (keep in sync with firmware header) -----

const I2C_OBJECT_ID = 10251;
const RS485_OBJECT_ID = 10252;
const UART_OBJECT_ID = 10253;

const I2C_RESOURCES = {
    type: 0,
    enabled: 1,
    open_state: 2,
    tx_bytes: 3,
    rx_bytes: 4,
    error_count: 5,
    last_error: 6,
    i2c_address: 7,
    mode: 8,
    reset_counters: 9,
    stats_window_ms: 10,
    tx_rate: 11,
    rx_rate: 12,
    tx_payload: 13,
    rx_buffer_pos: 14,
    rx_chunk: 15,
    rx_buffer_size: 16,
    tx_pin: 17,
    rx_pin: 18
};

const RS485_RESOURCES = {
    type: 0,
    enabled: 1,
    open_state: 2,
    tx_bytes: 3,
    rx_bytes: 4,
    error_count: 5,
    last_error: 6,
    baudrate: 7,
    modbus_unit_id: 8,
    mode: 9,
    reset_counters: 10,
    stats_window_ms: 11,
    tx_rate: 12,
    rx_rate: 13,
    tx_payload: 14,
    rx_buffer_pos: 15,
    rx_chunk: 16,
    rx_buffer_size: 17,
    tx_pin: 18,
    rx_pin: 19
};

const UART_RESOURCES = {
    type: 0,
    enabled: 1,
    open_state: 2,
    tx_bytes: 3,
    rx_bytes: 4,
    error_count: 5,
    last_error: 6,
    baudrate: 7,
    mode: 8,
    reset_counters: 9,
    stats_window_ms: 10,
    tx_rate: 11,
    rx_rate: 12,
    tx_payload: 13,
    rx_buffer_pos: 14,
    rx_chunk: 15,
    rx_buffer_size: 16,
    tx_pin: 17,
    rx_pin: 18
};

// Small async delay helper (ms)
function delay(ms) {
    return new Promise(function (resolve) { setTimeout(resolve, ms); });
}

// ========================== I2CSession ==========================

/**
 * @param {Lwm2mRestClient} client
 * @param {string} endpoint
 * @param {number} [instance=0]
 * @param {object} [logger]
 */
function I2CSession(client, endpoint, instance, logger) {
    this.client = client;
    this.endpoint = endpoint;
    this.instance = instance || 0;
    this.objectId = I2C_OBJECT_ID;
    this.resources = I2C_RESOURCES;
    this.logger = logger;
}

I2CSession.prototype._log = function (msg) {
    if (this.logger) this.logger.info('[I2CSession] ' + msg, true);
};

I2CSession.prototype._writeRes = async function (name, value, isBytes) {
    var resId = this.resources[name];
    if (resId === undefined) return;
    this._log('WRITE ' + name + '(res=' + resId + ') = ' + value);
    await this.client.writeResource(this.endpoint, this.objectId, this.instance, resId, value, isBytes || false);
    await delay(50);
};

I2CSession.prototype.open = async function (addr) {
    this._log('open(addr=0x' + addr.toString(16) + ')');
    await this._writeRes('i2c_address', addr);
    await this._writeRes('open_state', 'true');
    await this.resetCursor();
    await this._writeRes('rx_buffer_size', 16);
};

I2CSession.prototype.close = async function () {
    await this._writeRes('open_state', 'false');
};

I2CSession.prototype.resetCursor = async function () {
    await this._writeRes('rx_buffer_pos', 0);
};

I2CSession.prototype.setRxSize = async function (size) {
    await this._writeRes('rx_buffer_size', size);
};

I2CSession.prototype.write = async function (payload) {
    // payload: array of ints or Buffer
    var buf = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
    await this.client.writeResource(
        this.endpoint, this.objectId, this.instance,
        this.resources.tx_payload, buf, true
    );
    await delay(50);
};

I2CSession.prototype.read = async function () {
    var data = await this.client.readBytesResource(
        this.endpoint, this.objectId, this.instance,
        this.resources.rx_chunk
    );
    return data;
};

// ========================== UartSession ==========================

/**
 * @param {Lwm2mRestClient} client
 * @param {string} endpoint
 * @param {number} [instance=0]
 * @param {object} [options]  { objectId, resources, logger }
 */
function UartSession(client, endpoint, instance, options) {
    options = options || {};
    this.client = client;
    this.endpoint = endpoint;
    this.instance = instance || 0;
    this.objectId = options.objectId || RS485_OBJECT_ID;
    this.resources = options.resources || RS485_RESOURCES;
    this.logger = options.logger;
}

UartSession.prototype._log = function (msg) {
    if (this.logger) this.logger.info('[UartSession] ' + msg, true);
};

UartSession.prototype._has = function (name) {
    return this.resources[name] !== undefined;
};

UartSession.prototype._writeRes = async function (name, value, isBytes) {
    var resId = this.resources[name];
    if (resId === undefined) {
        this._log('SKIP ' + name + ': not in resources');
        return;
    }
    this._log('WRITE ' + name + '(res=' + resId + ') = ' + value);
    await this.client.writeResource(
        this.endpoint, this.objectId, this.instance, resId, value, isBytes || false
    );
    await delay(50);
};

/**
 * Open the UART / RS485 interface with given parameters.
 * @param {object} opts  { baudrate, txPin, rxPin, rxSize, modbusUnitId, mode }
 */
UartSession.prototype.open = async function (opts) {
    opts = opts || {};
    var baudrate = opts.baudrate || 115200;
    this._log('open(baud=' + baudrate + ', tx=' + opts.txPin + ', rx=' + opts.rxPin + ')');

    // Close first to allow reconfiguration
    if (this._has('open_state')) {
        await this._writeRes('open_state', 'false');
        await delay(100);
    }
    // Configure pins
    if (opts.txPin !== undefined && this._has('tx_pin')) {
        await this._writeRes('tx_pin', opts.txPin);
    }
    if (opts.rxPin !== undefined && this._has('rx_pin')) {
        await this._writeRes('rx_pin', opts.rxPin);
    }
    // Baudrate
    if (this._has('baudrate')) {
        await this._writeRes('baudrate', baudrate);
    }
    // Buffer size
    if (opts.rxSize !== undefined && this._has('rx_buffer_size')) {
        await this._writeRes('rx_buffer_size', opts.rxSize);
    }
    // Modbus unit id
    if (opts.modbusUnitId !== undefined && this._has('modbus_unit_id')) {
        await this._writeRes('modbus_unit_id', opts.modbusUnitId);
    }
    // Mode
    if (opts.mode !== undefined && this._has('mode')) {
        await this._writeRes('mode', opts.mode);
    }
    // Open
    if (this._has('open_state')) {
        await this._writeRes('open_state', 'true');
    }
    await this.resetCursor();
    this._log('open complete');
};

UartSession.prototype.close = async function () {
    this._log('close()');
    if (this._has('open_state')) {
        await this._writeRes('open_state', 'false');
    }
};

UartSession.prototype.resetCursor = async function () {
    if (this._has('rx_buffer_pos')) {
        await this._writeRes('rx_buffer_pos', 0);
    }
};

UartSession.prototype.setRxSize = async function (size) {
    if (this._has('rx_buffer_size')) {
        await this._writeRes('rx_buffer_size', size);
    }
};

UartSession.prototype.write = async function (payload) {
    var buf = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
    this._log('WRITE tx_payload: ' + buf.toString('hex'));
    await this.client.writeResource(
        this.endpoint, this.objectId, this.instance,
        this.resources.tx_payload, buf, true
    );
};

UartSession.prototype.read = async function () {
    try {
        var data = await this.client.readBytesResource(
            this.endpoint, this.objectId, this.instance,
            this.resources.rx_chunk
        );
        if (data && data.length > 0) {
            this._log('READ rx_chunk: ' + data.toString('hex'));
        }
        return data;
    } catch (_) {
        return Buffer.alloc(0);
    }
};

module.exports = {
    I2CSession: I2CSession,
    UartSession: UartSession,
    I2C_OBJECT_ID: I2C_OBJECT_ID,
    RS485_OBJECT_ID: RS485_OBJECT_ID,
    UART_OBJECT_ID: UART_OBJECT_ID,
    I2C_RESOURCES: I2C_RESOURCES,
    RS485_RESOURCES: RS485_RESOURCES,
    UART_RESOURCES: UART_RESOURCES
};
