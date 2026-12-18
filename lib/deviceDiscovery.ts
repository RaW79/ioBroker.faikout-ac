// Device discovery for Faikout ioBroker adapter
// Ports all 4 HTTP fetch functions from faikout_alias_generator_en.js v0.4.
// Uses built-in Node.js http module (no axios).

import * as http from 'node:http';
import { FIELDS, FIELD_WHITELIST } from './fieldDefinitions';
import type { TopicConfig } from './topicBuilder';
import { DEFAULT_TOPIC_CONFIG } from './topicBuilder';

/**
 *
 */
export interface XgpioPin {
    /**
     *
     */
    set: boolean;
    /**
     *
     */
    out: boolean;
    /**
     *
     */
    pwm: boolean;
    /**
     *
     */
    adc: boolean;
    /**
     *
     */
    name: string;
}

/**
 *
 */
export interface DeviceProfile {
    /**
     *
     */
    deviceId: string;
    /**
     *
     */
    appName: string;
    /**
     *
     */
    activeFields: Set<string>;
    /**
     *
     */
    topicConfig: TopicConfig;
    /**
     *
     */
    xgpioConfig: XgpioPin[];
    /**
     *
     */
    ip: string;
    /**
     *
     */
    fantype: number;
}

// Fetch the root page (no password required, password only guards /revk-settings)
function fetchPage(url: string): Promise<string> {
    return new Promise((resolve, reject) => {
        const req = http.get(url, (res) => {
            let html = '';
            res.on('data', (chunk: Buffer) => {
                html += chunk.toString();
            });
            res.on('end', () => resolve(html));
        });
        req.setTimeout(6000, () => {
            req.destroy();
            reject(new Error(`Kein Gerät unter ${url} erreichbar (Timeout)`));
        });
        req.on('error', (err: NodeJS.ErrnoException) => {
            reject(new Error(`Verbindung zu ${url} fehlgeschlagen: ${err.message}`));
        });
    });
}

// Fetch a /revk-settings page by page number.
// Uses POST with password if provided (firmware requires it to show settings content).
// Falls back to GET without password.
function fetchSettingsPage(ip: string, page: number, password?: string): Promise<string> {
    return new Promise((resolve, reject) => {
        const onError = (err: NodeJS.ErrnoException): void => {
            reject(new Error(`Verbindung zu ${ip} fehlgeschlagen: ${err.message}`));
        };
        const onTimeout = (): void => {
            reject(new Error(`Kein Gerät unter ${ip} erreichbar (Timeout)`));
        };

        const onHtml = (html: string): void => {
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
            const options: http.RequestOptions = {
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
                res.on('data', (chunk: Buffer) => {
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
        } else {
            const req = http.get(`http://${ip}/revk-settings?_page=${page}`, (res) => {
                let html = '';
                res.on('data', (chunk: Buffer) => {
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

// Step 1: Fetch active fields from device root page + extras page
// Ports fetchDeviceFields() from generator
async function fetchDeviceFields(
    ip: string,
    password?: string,
): Promise<{ activeFields: Set<string>; fantype: number }> {
    const [mainHtml, extrasHtml] = await Promise.all([fetchPage(`http://${ip}/`), fetchSettingsPage(ip, -2, password)]);

    const matches = mainHtml.match(/\bo\.([a-zA-Z]\w*)\b/g) ?? [];
    // Device HTML uses lowercase field names; restore exact FIELDS key casing
    // (e.g. 'whheating' from HTML → 'Whheating' as defined in FIELDS)
    const fieldsKeyMap = new Map(Object.keys(FIELDS).map((k) => [k.toLowerCase(), k]));
    const found = new Set(
        matches.map((m: string) => {
            const lower = m.slice(2).toLowerCase();
            return fieldsKeyMap.get(lower) ?? lower;
        }),
    );

    // Remove disabled optional features (must run before BLE expansion)
    for (const key of Object.keys(FIELDS)) {
        const disabled = new RegExp(`id="no${key}"[^>]*checked`, 'i').test(extrasHtml);
        if (disabled) {
            found.delete(key);
        }
    }

    // BLE: add ble sub-fields only if ble is still active after extras check
    if (found.has('ble')) {
        found.add('ble_temp');
        found.add('ble_hum');
        found.add('ble_bat');
        found.add('ble_volt');
    }

    // Always add whitelist fields
    for (const f of FIELD_WHITELIST) {
        found.add(f);
    }

    // Extract fantype from fantype select (page=-2, already fetched)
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

// Step 2: Fetch device ID and app name from settings page
// Ports fetchDeviceId() from generator
async function fetchDeviceId(ip: string, password?: string): Promise<{ deviceId: string; appName: string }> {
    const html = await fetchSettingsPage(ip, 0, password);

    // Case 2: IP responds but page contains no "faikout" marker
    if (!html.toLowerCase().includes('faikout')) {
        throw new Error(`IP antwortet, aber kein Faikout unter ${ip} gefunden`);
    }
    // Case 3: Faikout page, but device ID not in h1
    const match = html.match(/<h1[^>]*>([^\s<]+)/);
    if (!match) {
        throw new Error(`IP antwortet, aber Geräte-ID nicht gefunden (Passwort gesetzt?)`);
    }
    const deviceId = match[1];
    const appMatch = html.match(/Home<\/a>\s+([^\s<]+)<small>/);
    const appName = appMatch ? appMatch[1] : '';
    // Case 4: Faikout korrekt identifiziert
    return { deviceId, appName };
}

// Step 2b: Fetch xgpio configuration (OLA GPIO mod, page 1)
// Ports fetchXgpioConfig() from generator
async function fetchXgpioConfig(ip: string, password?: string): Promise<XgpioPin[]> {
    const emptyConfig = (): XgpioPin[] =>
        Array.from({ length: 5 }, () => ({ set: false, out: false, pwm: false, adc: false, name: '' }));

    try {
        const html = await fetchSettingsPage(ip, 1, password);
        const config: XgpioPin[] = [];
        for (let n = 1; n <= 5; n++) {
            const valM =
                html.match(new RegExp(`id="xgpio${n}"[^>]*value="([^"]*)"`)) ??
                html.match(new RegExp(`value="([^"]*)"[^>]*id="xgpio${n}"`));
            const gpioVal = valM ? valM[1].trim() : '';
            const set = gpioVal !== '' && gpioVal !== '0';
            const out = new RegExp(`id="xgpio${n}out"[^>]*checked`).test(html);
            const pwm = new RegExp(`id="xgpio${n}pwm"[^>]*checked`).test(html);
            const adc = new RegExp(`id="xgpio${n}adc"[^>]*checked`).test(html);
            const nameM =
                html.match(new RegExp(`id="xgpio${n}name"[^>]*value="([^"]*)"`)) ??
                html.match(new RegExp(`value="([^"]*)"[^>]*id="xgpio${n}name"`));
            const name = nameM ? nameM[1].trim() : '';
            config.push({ set, out, pwm, adc, name });
        }
        return config;
    } catch {
        return emptyConfig();
    }
}

// Step 2c: Fetch MQTT topic configuration from device (page -3)
// Ports fetchTopicConfig() from generator
async function fetchTopicConfig(ip: string, password?: string): Promise<TopicConfig> {
    try {
        const html = await fetchSettingsPage(ip, -3, password);
        function val(id: string): string | null {
            const m =
                html.match(new RegExp(`id="${id}"[^>]*value="([^"]*)"`)) ??
                html.match(new RegExp(`value="([^"]*)"[^>]*id="${id}"`));
            return m ? m[1].trim() : null;
        }
        const topiccommand = val('topiccommand') ?? DEFAULT_TOPIC_CONFIG.topiccommand;
        const topicsetting = val('topicsetting') ?? DEFAULT_TOPIC_CONFIG.topicsetting;
        const topicstate = val('topicstate') ?? DEFAULT_TOPIC_CONFIG.topicstate;
        const prefixapp = new RegExp('id="prefixapp"[^>]*checked').test(html);
        const prefixhost = new RegExp('id="prefixhost"[^>]*checked').test(html);
        return { topiccommand, topicsetting, topicstate, prefixapp, prefixhost };
    } catch {
        return { ...DEFAULT_TOPIC_CONFIG };
    }
}

// Main discovery function: runs all 4 fetches in parallel, returns DeviceProfile
/**
 *
 */
export async function discoverDevice(ip: string, password?: string): Promise<DeviceProfile> {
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
