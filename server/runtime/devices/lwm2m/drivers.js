/**
 * Sensor drivers for LwM2M stream interfaces.
 *
 * Direct JavaScript ports of edge-device-sdk/python/driver/*.py
 * Each driver uses an I2CSession or UartSession to exchange raw bytes
 * with the remote device and returns parsed sensor readings as a plain object.
 *
 * All functions are async.
 */
'use strict';

function delay(ms) {
    return new Promise(function (resolve) { setTimeout(resolve, ms); });
}

// ========================== ENS210 (I2C) ==========================
// Port of driver/ens210.py

var ENS210_REG_SENS_START = 0x22;
var ENS210_REG_T_VAL = 0x30;
var ENS210_REG_H_VAL = 0x33;

/**
 * Read temperature & humidity from an ENS210 via I2CSession.
 * @param {I2CSession} session  – already opened at device address (0x43)
 * @param {number} [delayMs=150]
 * @returns {Promise<{temperature_c: number|null, humidity_rh: number|null}>}
 */
async function readENS210(session, delayMs) {
    delayMs = delayMs || 150;

    // Start measurement
    await session.setRxSize(3);
    await session.resetCursor();
    await session.write([ENS210_REG_SENS_START, 0x03]);
    await delay(delayMs);

    // Read temperature
    await session.resetCursor();
    await session.setRxSize(3);
    await session.write([ENS210_REG_T_VAL]);
    await delay(5);
    var tempRaw = await session.read();

    // Read humidity
    await session.resetCursor();
    await session.setRxSize(3);
    await session.write([ENS210_REG_H_VAL]);
    await delay(5);
    var humRaw = await session.read();

    function parseTriplet(raw) {
        if (!raw || raw.length < 3) return null;
        var valid = raw[2] & 0x01;
        if (!valid) return null;
        return (raw[1] << 8) | raw[0];
    }

    var tVal = parseTriplet(tempRaw);
    var hVal = parseTriplet(humRaw);
    var temperature = (tVal !== null) ? (tVal / 64.0) - 273.15 : null;
    var humidity = (hVal !== null) ? Math.min(Math.max(hVal / 512.0, 0), 100) : null;

    return {
        temperature_c: temperature,
        humidity_rh: humidity
    };
}

// ========================== SHT3x (I2C) ==========================
// Port of driver/sht3x.py

var SHT3X_CMD_RESET = [0x30, 0xA2];
var SHT3X_CMD_HIGH = [0x2C, 0x06];
var SHT3X_CMD_MED = [0x2C, 0x0D];
var SHT3X_CMD_LOW = [0x2C, 0x10];

/**
 * Read temperature & humidity from an SHT3x via I2CSession.
 * @param {I2CSession} session – already opened at device address (0x44 or 0x45)
 * @param {string} [repeatability='high']
 * @param {number} [delayMs=1]
 * @returns {Promise<{temperature_c: number|null, humidity_rh: number|null}>}
 */
async function readSHT3x(session, repeatability, delayMs) {
    repeatability = repeatability || 'high';
    delayMs = (delayMs !== undefined) ? delayMs : 1;

    await session.resetCursor();
    await session.write(SHT3X_CMD_RESET);
    await delay(2);

    var cmd = SHT3X_CMD_HIGH;
    if (repeatability === 'med') cmd = SHT3X_CMD_MED;
    else if (repeatability === 'low') cmd = SHT3X_CMD_LOW;

    await session.setRxSize(6);
    await session.resetCursor();
    await session.write(cmd);
    await delay(delayMs);

    await session.resetCursor();
    await session.setRxSize(6);
    var data = await session.read();

    if (!data || data.length < 6) {
        return { temperature_c: null, humidity_rh: null, error: 'Incomplete data' };
    }

    var tempRaw = (data[0] << 8) | data[1];
    var tempCrc = data[2];
    var humRaw = (data[3] << 8) | data[4];
    var humCrc = data[5];

    function crc8(buf) {
        var crc = 0xFF;
        for (var i = 0; i < buf.length; i++) {
            crc ^= buf[i];
            for (var b = 0; b < 8; b++) {
                if (crc & 0x80) crc = ((crc << 1) ^ 0x31) & 0xFF;
                else crc = (crc << 1) & 0xFF;
            }
        }
        return crc;
    }

    var tempValid = crc8(data.slice(0, 2)) === tempCrc;
    var humValid = crc8(data.slice(3, 5)) === humCrc;
    var temperature = tempValid ? (-45 + (175 * tempRaw / 65535.0)) : null;
    var humidity = humValid ? (100 * humRaw / 65535.0) : null;

    return {
        temperature_c: temperature,
        humidity_rh: humidity
    };
}

// ========================== FlowMeter (UART / RS485 Modbus) ==========================
// Port of driver/flow_meter.py

var FLOW_DEFAULTS = {
    unitId: 1,
    registerAddress: 0,
    registerCount: 4,
    flowScale: 100000.0,
    volumeScale: 10000.0,
    timeoutMs: 1000
};

function crc16Modbus(buf) {
    var crc = 0xFFFF;
    for (var i = 0; i < buf.length; i++) {
        crc ^= buf[i];
        for (var b = 0; b < 8; b++) {
            if (crc & 0x0001) crc = (crc >> 1) ^ 0xA001;
            else crc >>= 1;
        }
    }
    return crc & 0xFFFF;
}

function decodeBcd32(value) {
    return (
        ((value >> 28) & 0xF) * 10000000 +
        ((value >> 24) & 0xF) * 1000000 +
        ((value >> 20) & 0xF) * 100000 +
        ((value >> 16) & 0xF) * 10000 +
        ((value >> 12) & 0xF) * 1000 +
        ((value >> 8) & 0xF) * 100 +
        ((value >> 4) & 0xF) * 10 +
        (value & 0xF)
    );
}

function buildReadHoldingRequest(unitId, address, count) {
    var frame = Buffer.from([
        unitId, 0x03,
        (address >> 8) & 0xFF, address & 0xFF,
        (count >> 8) & 0xFF, count & 0xFF
    ]);
    var crc = crc16Modbus(frame);
    return Buffer.concat([frame, Buffer.from([crc & 0xFF, (crc >> 8) & 0xFF])]);
}

function extractModbusFrame(buffer, unitId, func, byteCount) {
    var expectedLen = 5 + byteCount;
    if (buffer.length < expectedLen) return null;
    for (var start = 0; start <= buffer.length - expectedLen; start++) {
        if (buffer[start] !== unitId || buffer[start + 1] !== func || buffer[start + 2] !== byteCount) continue;
        var frame = buffer.slice(start, start + expectedLen);
        var crc = crc16Modbus(frame.slice(0, -2));
        if (frame[frame.length - 2] === (crc & 0xFF) && frame[frame.length - 1] === ((crc >> 8) & 0xFF)) {
            return frame;
        }
    }
    return null;
}

/**
 * Read holding registers via Modbus over a UartSession.
 * @param {UartSession} session
 * @param {number} unitId
 * @param {number} address
 * @param {number} count
 * @param {number} [timeoutMs=1000]
 * @returns {Promise<number[]|null>}
 */
async function readHoldingRegisters(session, unitId, address, count, timeoutMs) {
    timeoutMs = timeoutMs || 1000;
    var request = buildReadHoldingRequest(unitId, address, count);
    await session.resetCursor();
    await session.write(request);

    var byteCount = count * 2;
    var buffer = Buffer.alloc(0);
    var deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
        var chunk = await session.read();
        if (chunk && chunk.length > 0) {
            buffer = Buffer.concat([buffer, chunk]);
            var frame = extractModbusFrame(buffer, unitId, 0x03, byteCount);
            if (frame) {
                var payload = frame.slice(3, -2);
                var registers = [];
                for (var i = 0; i < payload.length; i += 2) {
                    registers.push((payload[i] << 8) | payload[i + 1]);
                }
                return registers;
            }
        }
        await delay(20);
    }
    return null;
}

/**
 * Read flow rate and total volume from a Modbus flow meter.
 * @param {UartSession} session – already opened
 * @param {object} [config]  overrides for FLOW_DEFAULTS
 * @returns {Promise<{flow_rate: number|null, total_volume: number|null}>}
 */
async function readFlowMeter(session, config) {
    var cfg = Object.assign({}, FLOW_DEFAULTS, config || {});
    var regs = await readHoldingRegisters(session, cfg.unitId, cfg.registerAddress, cfg.registerCount, cfg.timeoutMs);
    if (!regs || regs.length < 4) {
        return { flow_rate: null, total_volume: null };
    }
    var flowRateRaw = (regs[2] << 16) | regs[3];
    var totalVolumeRaw = (regs[0] << 16) | regs[1];
    var flowRate = decodeBcd32(flowRateRaw) / cfg.flowScale;
    var totalVolume = decodeBcd32(totalVolumeRaw) / cfg.volumeScale;
    return { flow_rate: flowRate, total_volume: totalVolume };
}

// ========================== Exports ==========================

module.exports = {
    // I2C drivers
    readENS210: readENS210,
    readSHT3x: readSHT3x,

    // UART / RS485 drivers
    readFlowMeter: readFlowMeter,
    readHoldingRegisters: readHoldingRegisters,

    // Utilities (for custom drivers)
    crc16Modbus: crc16Modbus,
    decodeBcd32: decodeBcd32,
    delay: delay
};
