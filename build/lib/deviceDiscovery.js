"use strict";
var __createBinding = (this && this.__createBinding) || (Object.create ? (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    var desc = Object.getOwnPropertyDescriptor(m, k);
    if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
      desc = { enumerable: true, get: function() { return m[k]; } };
    }
    Object.defineProperty(o, k2, desc);
}) : (function(o, m, k, k2) {
    if (k2 === undefined) k2 = k;
    o[k2] = m[k];
}));
var __setModuleDefault = (this && this.__setModuleDefault) || (Object.create ? (function(o, v) {
    Object.defineProperty(o, "default", { enumerable: true, value: v });
}) : function(o, v) {
    o["default"] = v;
});
var __importStar = (this && this.__importStar) || (function () {
    var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function (o) {
            var ar = [];
            for (var k in o) if (Object.prototype.hasOwnProperty.call(o, k)) ar[ar.length] = k;
            return ar;
        };
        return ownKeys(o);
    };
    return function (mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        __setModuleDefault(result, mod);
        return result;
    };
})();
Object.defineProperty(exports, "__esModule", { value: true });
exports.discoverDevice = discoverDevice;
const http = __importStar(require("node:http"));
const fieldDefinitions_1 = require("./fieldDefinitions");
const topicBuilder_1 = require("./topicBuilder");
function fetchPage(url) {
    return new Promise((resolve, reject) => {
        const req = http.get(url, (res) => {
            let html = '';
            res.on('data', (chunk) => {
                html += chunk.toString();
            });
            res.on('end', () => resolve(html));
        });
        req.setTimeout(6000, () => {
            req.destroy();
            reject(new Error(`Kein Gerät unter ${url} erreichbar (Timeout)`));
        });
        req.on('error', (err) => {
            reject(new Error(`Verbindung zu ${url} fehlgeschlagen: ${err.message}`));
        });
    });
}
function fetchSettingsPage(ip, page, password) {
    return new Promise((resolve, reject) => {
        const onError = (err) => {
            reject(new Error(`Verbindung zu ${ip} fehlgeschlagen: ${err.message}`));
        };
        const onTimeout = () => {
            reject(new Error(`Kein Gerät unter ${ip} erreichbar (Timeout)`));
        };
        const onHtml = (html) => {
            if (html.includes('Password required to change settings')) {
                reject(new Error(`Gerät ${ip} ist passwortgeschützt – bitte Passwort im Adapter eintragen`));
                return;
            }
            if (html.includes('Wrong password')) {
                reject(new Error(`Falsches Passwort für Gerät ${ip}`));
                return;
            }
            resolve(html);
        };
        if (password) {
            const body = `password=${encodeURIComponent(password)}&_page=${page}`;
            const options = {
                hostname: ip,
                port: 80,
                path: '/revk-settings',
                method: 'POST',
                headers: {
                    'Content-Type': 'application/x-www-form-urlencoded',
                    'Content-Length': Buffer.byteLength(body),
                },
            };
            const req = http.request(options, (res) => {
                let html = '';
                res.on('data', (chunk) => {
                    html += chunk.toString();
                });
                res.on('end', () => onHtml(html));
            });
            req.setTimeout(6000, () => {
                req.destroy();
                onTimeout();
            });
            req.on('error', onError);
            req.write(body);
            req.end();
        }
        else {
            const req = http.get(`http://${ip}/revk-settings?_page=${page}`, (res) => {
                let html = '';
                res.on('data', (chunk) => {
                    html += chunk.toString();
                });
                res.on('end', () => onHtml(html));
            });
            req.setTimeout(6000, () => {
                req.destroy();
                onTimeout();
            });
            req.on('error', onError);
        }
    });
}
async function fetchDeviceFields(ip, password) {
    const [mainHtml, extrasHtml] = await Promise.all([fetchPage(`http://${ip}/`), fetchSettingsPage(ip, -2, password)]);
    const matches = mainHtml.match(/\bo\.([a-zA-Z]\w*)\b/g) ?? [];
    const fieldsKeyMap = new Map(Object.keys(fieldDefinitions_1.FIELDS).map((k) => [k.toLowerCase(), k]));
    const found = new Set(matches.map((m) => {
        const lower = m.slice(2).toLowerCase();
        return fieldsKeyMap.get(lower) ?? lower;
    }));
    for (const key of Object.keys(fieldDefinitions_1.FIELDS)) {
        const disabled = new RegExp(`id="no${key}"[^>]*checked`, 'i').test(extrasHtml);
        if (disabled) {
            found.delete(key);
        }
    }
    if (found.has('ble')) {
        found.add('ble_temp');
        found.add('ble_hum');
        found.add('ble_bat');
        found.add('ble_volt');
    }
    for (const f of fieldDefinitions_1.FIELD_WHITELIST) {
        found.add(f);
    }
    let fantype = 0;
    const fantypeBlock = extrasHtml.match(/name="_fantype"[\s\S]{0,600}?<\/select>/);
    if (fantypeBlock) {
        const sel = fantypeBlock[0].match(/<option value="(\d+)"[^>]*selected/);
        if (sel) {
            fantype = parseInt(sel[1], 10);
        }
    }
    return { activeFields: found, fantype };
}
async function fetchDeviceId(ip, password) {
    const html = await fetchSettingsPage(ip, 0, password);
    if (!html.toLowerCase().includes('faikout')) {
        throw new Error(`IP antwortet, aber kein Faikout unter ${ip} gefunden`);
    }
    const match = html.match(/<h1[^>]*>([^\s<]+)/);
    if (!match) {
        throw new Error(`IP antwortet, aber Geräte-ID nicht gefunden (Passwort gesetzt?)`);
    }
    const deviceId = match[1];
    const appMatch = html.match(/Home<\/a>\s+([^\s<]+)<small>/);
    const appName = appMatch ? appMatch[1] : '';
    return { deviceId, appName };
}
async function fetchXgpioConfig(ip, password) {
    const emptyConfig = () => Array.from({ length: 5 }, () => ({ set: false, out: false, pwm: false, adc: false, name: '' }));
    try {
        const html = await fetchSettingsPage(ip, 1, password);
        const config = [];
        for (let n = 1; n <= 5; n++) {
            const valM = html.match(new RegExp(`id="xgpio${n}"[^>]*value="([^"]*)"`)) ??
                html.match(new RegExp(`value="([^"]*)"[^>]*id="xgpio${n}"`));
            const gpioVal = valM ? valM[1].trim() : '';
            const set = gpioVal !== '' && gpioVal !== '0';
            const out = new RegExp(`id="xgpio${n}out"[^>]*checked`).test(html);
            const pwm = new RegExp(`id="xgpio${n}pwm"[^>]*checked`).test(html);
            const adc = new RegExp(`id="xgpio${n}adc"[^>]*checked`).test(html);
            const nameM = html.match(new RegExp(`id="xgpio${n}name"[^>]*value="([^"]*)"`)) ??
                html.match(new RegExp(`value="([^"]*)"[^>]*id="xgpio${n}name"`));
            const name = nameM ? nameM[1].trim() : '';
            config.push({ set, out, pwm, adc, name });
        }
        return config;
    }
    catch {
        return emptyConfig();
    }
}
async function fetchTopicConfig(ip, password) {
    try {
        const html = await fetchSettingsPage(ip, -3, password);
        function val(id) {
            const m = html.match(new RegExp(`id="${id}"[^>]*value="([^"]*)"`)) ??
                html.match(new RegExp(`value="([^"]*)"[^>]*id="${id}"`));
            return m ? m[1].trim() : null;
        }
        const topiccommand = val('topiccommand') ?? topicBuilder_1.DEFAULT_TOPIC_CONFIG.topiccommand;
        const topicsetting = val('topicsetting') ?? topicBuilder_1.DEFAULT_TOPIC_CONFIG.topicsetting;
        const topicstate = val('topicstate') ?? topicBuilder_1.DEFAULT_TOPIC_CONFIG.topicstate;
        const prefixapp = new RegExp('id="prefixapp"[^>]*checked').test(html);
        const prefixhost = new RegExp('id="prefixhost"[^>]*checked').test(html);
        return { topiccommand, topicsetting, topicstate, prefixapp, prefixhost };
    }
    catch {
        return { ...topicBuilder_1.DEFAULT_TOPIC_CONFIG };
    }
}
async function discoverDevice(ip, password) {
    const [{ activeFields, fantype }, { deviceId, appName }, xgpioConfig, topicConfig] = await Promise.all([
        fetchDeviceFields(ip, password),
        fetchDeviceId(ip, password),
        fetchXgpioConfig(ip, password),
        fetchTopicConfig(ip, password),
    ]);
    return {
        deviceId,
        appName,
        activeFields,
        topicConfig,
        xgpioConfig,
        ip,
        fantype,
    };
}
