import express from 'express';
import {mountLedger} from './lib/pilot-ledger.js';
import { mountFlightManagement, DOCUMENT_SCHEMA } from './lib/flight-management.js';
import {mountAviationImports,IMPORT_SCHEMA} from './lib/aviation-import-routes.js';
import path from 'path';
import fs from 'fs';
import { fileURLToPath } from 'url';
import { createHmac, randomUUID, timingSafeEqual } from 'crypto';
import {
  generateAuthenticationOptions,
  generateRegistrationOptions,
  verifyAuthenticationResponse,
  verifyRegistrationResponse
} from '@simplewebauthn/server';
import { degrees, PDFDocument, StandardFonts, rgb } from 'pdf-lib';
import fontkit from '@pdf-lib/fontkit';
import { airports as bundledAirports } from './data/airports.js';
import { dispatchToPdfBuffer } from './lib/dispatch-document.js';
import { capturePdfPage, journeyLogLines } from './lib/flight-document-preview.js';
import { parseMovementUtc, movementOrderError } from './lib/flight-movement-time.js';
import { createWeatherService } from './lib/weather-service.js';
import { createRadarService } from './lib/fmi-radar.js';
import { createEfhvWeather } from './lib/efhv-weather.js';
import { createAirportSources } from './lib/airport-sources.js';

const stationWeather = createWeatherService();
const radarWeather = createRadarService();
const efhvWeather = createEfhvWeather();
const airportSources = createAirportSources();

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const PORT = process.env.PORT || 3000;
const PILOT_ACCESS_CODE = process.env.PILOT_ACCESS_CODE || 'NATGLOBEOPS';
const PILOT_COOKIE_NAME = 'ng_pilot_access';
const PILOT_SESSION_SECRET = String(process.env.PILOT_SESSION_SECRET || PILOT_ACCESS_CODE || 'NATGLOBEOPS');
const PILOT_SESSION_MAX_AGE_SECONDS = Math.max(
  15 * 60,
  Number(process.env.PILOT_SESSION_MAX_AGE_SECONDS) || (12 * 60 * 60)
);
const WALLET_ASSETS_DIR = path.join(__dirname, 'wallet-assets');
const PUBLIC_SITE_URL = String(process.env.PUBLIC_SITE_URL || 'https://ngaprivateaviation.com').replace(/\/$/, '');
const WEBAUTHN_RP_NAME = 'NGA Private Aviation Pilot Ops';
const WEBAUTHN_CHALLENGE_TTL_MS = 5 * 60 * 1000;

// The public domain opens the passenger experience. ACARS remains available to crew at /acars.
app.get('/', (req, res) => {
  res.redirect('/bookings');
});

app.get('/acars', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.get('/vendor/simplewebauthn-browser.js', (req, res) => {
  res.setHeader('Cache-Control', 'public, max-age=86400');
  res.type('application/javascript');
  res.sendFile(path.join(__dirname, 'node_modules', '@simplewebauthn', 'browser', 'dist', 'bundle', 'index.umd.min.js'));
});

app.use('/vendor/leaflet', express.static(path.join(__dirname, 'node_modules', 'leaflet', 'dist'), {
  maxAge: '1d'
}));
app.use('/vendor/maplibre-gl', express.static(path.join(__dirname, 'node_modules', 'maplibre-gl', 'dist'), {
  maxAge: '1d'
}));

app.use(express.static(path.join(__dirname, 'public'), {
  setHeaders(res, filePath) {
    if (filePath.endsWith('.woff2')) res.setHeader('Access-Control-Allow-Origin', '*');
  }
}));
app.get('/vendor/ledger-zip.js', (req,res)=>res.sendFile(path.join(__dirname,'node_modules','fflate','esm','browser.js')));
const parseStandardJson=express.json();
app.use((req,res,next)=>req.path.startsWith('/api/pilot-ledger')?next():parseStandardJson(req,res,next));

const AIRPORT_DB_TTL_MS = 24 * 60 * 60 * 1000;
const WEATHER_CACHE_TTL_MS = 90 * 1000;
const NEGATIVE_CACHE_TTL_MS = 15 * 1000;

const FETCH_TIMEOUT_AIRPORT_DB_MS = 10000;
const FETCH_TIMEOUT_WINDS_MS = 5500;

const FALLBACK_SEARCH_LIMIT = 16;
const FALLBACK_BATCH_SIZE = 4;
const SUGGESTED_ALTN_LIMIT = 12;

const OURAIRPORTS_CSV_URL = 'https://davidmegginson.github.io/ourairports-data/airports.csv';
const OURAIRPORTS_RUNWAYS_CSV_URL = 'https://davidmegginson.github.io/ourairports-data/runways.csv';
const OURAIRPORTS_NAVAIDS_CSV_URL = 'https://davidmegginson.github.io/ourairports-data/navaids.csv';
const OPERATING_COST_EUR_PER_HOUR = 300;
const PUBLIC_AIRCRAFT_TYPE = 'PA-28R';
const HANKO_SCENIC_EXPERIENCE = 'HANKO_REGATTA_SCENIC';
const HELSINKI_CITY_SCENIC_EXPERIENCE = 'HELSINKI_CITY_SCENIC';
const HELSINKI_CITY_SIGHTSEEING_CODE = 'HKI';
const HELSINKI_DAY_VARIANT = 'DAY';
const HELSINKI_NIGHT_VARIANT = 'NIGHT';
const HANKO_SCENIC_DURATION_MIN = 30;
const HELSINKI_CITY_SCENIC_DURATION_MIN = 45;
const FIXED_BOOKING_ROUTE_PRICES = {
  'EFHK-EFHN': { oneWay: 499, roundtrip: 998, label: 'ESTIMATED HELSINKI-VANTAA-HANKO / AIRPORT FEES INCLUDED' },
  'EFHN-EFHK': { oneWay: 499, roundtrip: 998, label: 'ESTIMATED HANKO-HELSINKI-VANTAA / AIRPORT FEES INCLUDED' },
  'EFHN-EFHN': { oneWay: 30, roundtrip: 30, label: 'FIXED HANKO REGATTA SCENIC OVERFLIGHT' },
  'EFNU-EFNU': { oneWay: 125, roundtrip: 125, label: 'ESTIMATED HELSINKI CITY SCENIC OVERFLIGHT' }
};

const costShareFlights = [
  {
    id: 'NG-CS-241',
    date: '2026-07-04',
    timeUtc: '0900Z',
    title: 'Helsinki Archipelago Scenic',
    dep: 'EFHV',
    arr: 'EFHV',
    route: 'EFHV - PORVOO - LOVIISA - SIPOO - EFHV',
    aircraft: PUBLIC_AIRCRAFT_TYPE,
    duration: '01H15',
    seatsTotal: 3,
    seatsAvailable: 2,
    costPerSeatEur: 95,
    status: 'OPEN',
    highlights: ['COASTAL VFR', 'WINDOW SEATS', 'PHOTO ORBITS IF WX ALLOWS'],
    notes: 'Shared-cost private flight. Final go/no-go depends on pilot, weather, aircraft status, and passenger fit.'
  },
  {
    id: 'NG-CS-242',
    date: '2026-07-11',
    timeUtc: '1000Z',
    title: 'Tallinn Lunch Hop',
    dep: 'EFHK',
    arr: 'EETN',
    route: 'EFHK - GULF OF FINLAND - EETN',
    aircraft: PUBLIC_AIRCRAFT_TYPE,
    duration: '00H55 EACH WAY',
    seatsTotal: 3,
    seatsAvailable: 3,
    costPerSeatEur: 145,
    status: 'INTEREST',
    highlights: ['CROSS-BORDER', 'PASSPORT REQUIRED', 'DAY RETURN'],
    notes: 'Expression of interest only until schedule, handling, customs, and weather are confirmed.'
  },
  {
    id: 'NG-CS-243',
    date: '2026-07-19',
    timeUtc: '1200Z',
    title: 'Lake Finland Discovery',
    dep: 'EFHV',
    arr: 'EFJO',
    route: 'EFHV - LAHTI - JYVASKYLA - EFJO',
    aircraft: PUBLIC_AIRCRAFT_TYPE,
    duration: '01H40',
    seatsTotal: 3,
    seatsAvailable: 1,
    costPerSeatEur: 130,
    status: 'LIMITED',
    highlights: ['LAKES ROUTE', 'ONE-WAY OPTION', 'LIGHT BAG ONLY'],
    notes: 'Best suited for flexible passengers; return arrangements are separate unless added by pilot.'
  }
];

const bookingRequests = [];
const bookingAvailability = new Map();
const bookingTimeline = new Map();
const bookingManageLinkThrottle = new Map();
const pilotPasskeys = new Map();
const passkeyRegistrationChallenges = new Map();
const passkeyAuthenticationChallenges = new Map();
const crewLogbookEntries = [];
const AIRCRAFT_STATUS_KEY = 'PA28R-PRIMARY';
const AIRCRAFT_STATUS_LOG_LIMIT = 120;
let aircraftOperationalStatus = {
  version: 'NGA-AIRCRAFT-STATUS-2026-07',
  aircraftKey: AIRCRAFT_STATUS_KEY,
  serviceability: 'RESTRICTED',
  fuelOnBoardGal: null,
  oilQuarts: null,
  tachHours: null,
  airframeHours: null,
  nextMaintenanceDate: '',
  nextMaintenanceTachHours: null,
  maintenanceNote: '',
  statusNote: '',
  updatedAt: '',
  updatedBy: '',
  fuelLog: []
};
let bookingPool = null;
let bookingStoreStatus = {
  mode: 'INITIALIZING',
  loadedRequests: 0,
  loadedCrewLogbookEntries: 0,
  warning: ''
};

async function initializeBookingStore() {
  if (!process.env.DATABASE_URL) {
    bookingStoreStatus = {
      mode: 'TEMPORARY',
      loadedRequests: 0,
      loadedCrewLogbookEntries: 0,
      warning: 'DATABASE_URL NOT SET'
    };
    console.warn('BOOKING STORE: DATABASE_URL not set; using temporary runtime storage.');
    return;
  }

  let pool = null;
  try {
    const { Pool } = await import('pg');
    pool = new Pool({
      connectionString: process.env.DATABASE_URL,
      ssl: process.env.NODE_ENV === 'production' ? { rejectUnauthorized: false } : false
    });
    await pool.query(`
      CREATE TABLE IF NOT EXISTS booking_requests (
        id TEXT PRIMARY KEY,
        payload JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);
    const requests = await pool.query('SELECT payload FROM booking_requests ORDER BY created_at ASC');
    bookingPool = pool;
    bookingRequests.push(...requests.rows.map(row => row.payload));
    bookingStoreStatus = {
      mode: 'POSTGRESQL',
      loadedRequests: bookingRequests.length,
      loadedCrewLogbookEntries: 0,
      warning: ''
    };
  } catch (err) {
    if (pool) await pool.end().catch(() => {});
    bookingPool = null;
    bookingStoreStatus = {
      mode: 'TEMPORARY',
      loadedRequests: 0,
      loadedCrewLogbookEntries: 0,
      warning: String(err.message || 'DATABASE CONNECTION FAILED').slice(0, 240)
    };
    console.error('BOOKING STORE: database unavailable; using temporary runtime storage.', err.message);
    return;
  }

  const loadSupportingStore = async (label, operation) => {
    try {
      await operation();
    } catch (err) {
      bookingStoreStatus.warning = [bookingStoreStatus.warning, `${label}: ${err.message}`]
        .filter(Boolean)
        .join(' / ')
        .slice(0, 500);
      console.error(`BOOKING STORE: ${label} unavailable; core booking records remain connected.`, err.message);
    }
  };

  await loadSupportingStore('availability', async () => {
    await bookingPool.query(`
      CREATE TABLE IF NOT EXISTS booking_availability (
        date DATE PRIMARY KEY,
        is_open BOOLEAN NOT NULL,
        note TEXT NOT NULL DEFAULT '',
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);
    const availability = await bookingPool.query('SELECT date, is_open, note, updated_at FROM booking_availability');
    availability.rows.forEach(row => bookingAvailability.set(String(row.date).slice(0, 10), {
      isOpen: row.is_open,
      note: row.note,
      updatedAt: row.updated_at
    }));
  });

  await loadSupportingStore('timeline', async () => {
    await bookingPool.query(`
      CREATE TABLE IF NOT EXISTS booking_timeline (
        id TEXT PRIMARY KEY,
        request_id TEXT NOT NULL,
        event_type TEXT NOT NULL,
        note TEXT NOT NULL DEFAULT '',
        actor TEXT NOT NULL DEFAULT 'SYSTEM',
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);
    await bookingPool.query("ALTER TABLE booking_timeline ADD COLUMN IF NOT EXISTS actor TEXT NOT NULL DEFAULT 'SYSTEM'");
    const timeline = await bookingPool.query('SELECT id, request_id, event_type, note, actor, created_at FROM booking_timeline ORDER BY created_at ASC');
    timeline.rows.forEach(row => {
      const items = bookingTimeline.get(row.request_id) || [];
      items.push({ id: row.id, type: row.event_type, note: row.note, actor: row.actor || 'SYSTEM', createdAt: row.created_at });
      bookingTimeline.set(row.request_id, items);
    });
  });

  await loadSupportingStore('passkeys', async () => {
    await bookingPool.query(`
      CREATE TABLE IF NOT EXISTS pilot_passkeys (
        id TEXT PRIMARY KEY,
        profile_role TEXT NOT NULL,
        profile_name TEXT NOT NULL,
        credential_id TEXT NOT NULL UNIQUE,
        public_key TEXT NOT NULL,
        counter BIGINT NOT NULL DEFAULT 0,
        transports JSONB NOT NULL DEFAULT '[]'::jsonb,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        last_used_at TIMESTAMPTZ
      )
    `);
    const passkeys = await bookingPool.query('SELECT id, profile_role, profile_name, credential_id, public_key, counter, transports, created_at, last_used_at FROM pilot_passkeys ORDER BY created_at ASC');
    passkeys.rows.forEach(row => {
      pilotPasskeys.set(row.credential_id, {
        id: row.id,
        profileRole: row.profile_role,
        profileName: row.profile_name,
        credentialId: row.credential_id,
        publicKey: row.public_key,
        counter: Number(row.counter || 0),
        transports: Array.isArray(row.transports) ? row.transports : [],
        createdAt: row.created_at,
        lastUsedAt: row.last_used_at
      });
    });
  });

  await loadSupportingStore('aircraft status', async () => {
    await bookingPool.query(`
      CREATE TABLE IF NOT EXISTS aircraft_operational_status (
        aircraft_key TEXT PRIMARY KEY,
        payload JSONB NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);
    const aircraftStatus = await bookingPool.query('SELECT payload FROM aircraft_operational_status WHERE aircraft_key = $1', [AIRCRAFT_STATUS_KEY]);
    if (aircraftStatus.rows[0]?.payload) {
      aircraftOperationalStatus = normalizeAircraftOperationalStatus(aircraftStatus.rows[0].payload, aircraftOperationalStatus);
    }
  });

  await loadSupportingStore('flight documents', () => bookingPool.query(DOCUMENT_SCHEMA));
  await loadSupportingStore('flight imports', () => bookingPool.query(IMPORT_SCHEMA));
  await loadSupportingStore('crew logbook', async () => {
    await bookingPool.query(`
      CREATE TABLE IF NOT EXISTS crew_logbook_entries (
        id TEXT PRIMARY KEY,
        crew_key TEXT NOT NULL,
        payload JSONB NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )
    `);
    await bookingPool.query('CREATE INDEX IF NOT EXISTS crew_logbook_entries_crew_key_idx ON crew_logbook_entries (crew_key)');
    const entries = await bookingPool.query('SELECT payload FROM crew_logbook_entries ORDER BY created_at ASC');
    crewLogbookEntries.push(...entries.rows.map(row => row.payload).filter(entry => entry && typeof entry === 'object'));
    bookingStoreStatus.loadedCrewLogbookEntries = crewLogbookEntries.length;
  });

  console.log(`BOOKING STORE: loaded ${bookingRequests.length} requests from PostgreSQL.`);
}

const bookingStoreReady = initializeBookingStore();
// The private ledger never uses the transient booking fallback. The optional
// local server binds only to loopback and cannot address a production DB.
const localLedger=process.env.NGA_LOCAL_LEDGER==='1' && process.env.NODE_ENV!=='production' && !process.env.DATABASE_URL;
const ledgerDb=localLedger?new (await import('@electric-sql/pglite')).PGlite(process.env.NGA_LEDGER_DIR||'memory://'):null;
mountLedger(app,{auth:requirePilotAccess,crew:requireCrewLogbookAccess,owner:crewLogbookOwner,
  verifyCode:(req,code)=>pilotAccessProfiles().some(p=>p.active&&p.role===req.pilotSession.role&&p.name===req.pilotSession.name&&p.code===code),
  ready:bookingStoreReady,pool:()=>ledgerDb||bookingPool,catalogue:async()=>[...bundledAirports,...await loadAirportDatabase(),...ledgerAirports],local:localLedger,
  configured:()=>Boolean(process.env.PILOT_ACCESS_CODE&&process.env.PILOT_SESSION_SECRET?.length>=24)});

async function persistBookingRequest(request) {
  if (!bookingPool) return;
  await bookingPool.query(
    `INSERT INTO booking_requests (id, payload, created_at) VALUES ($1, $2::jsonb, $3)
     ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload`,
    [request.id, JSON.stringify(request), request.createdAt || new Date().toISOString()]
  );
}

async function persistCrewLogbookEntry(entry) {
  if (!bookingPool) return;
  await bookingPool.query(
    `INSERT INTO crew_logbook_entries (id, crew_key, payload, created_at, updated_at)
     VALUES ($1, $2, $3::jsonb, $4, $5)
     ON CONFLICT (id) DO UPDATE SET
       crew_key = EXCLUDED.crew_key,
       payload = EXCLUDED.payload,
       updated_at = EXCLUDED.updated_at`,
    [entry.id, entry.crewKey, JSON.stringify(entry), entry.createdAt, entry.updatedAt]
  );
}

async function removeBookingRequest(requestId) {
  if (!bookingPool) return;
  await bookingPool.query('DELETE FROM booking_timeline WHERE request_id = $1', [requestId]);
  await bookingPool.query('DELETE FROM booking_requests WHERE id = $1', [requestId]);
}

async function persistAvailability(date, item) {
  if (!bookingPool) return;
  await bookingPool.query(
    `INSERT INTO booking_availability (date, is_open, note, updated_at) VALUES ($1, $2, $3, NOW())
     ON CONFLICT (date) DO UPDATE SET is_open = EXCLUDED.is_open, note = EXCLUDED.note, updated_at = NOW()`,
    [date, item.isOpen, item.note || '']
  );
}

async function persistAircraftOperationalStatus() {
  if (!bookingPool) return;
  await bookingPool.query(
    `INSERT INTO aircraft_operational_status (aircraft_key, payload, updated_at) VALUES ($1, $2::jsonb, NOW())
     ON CONFLICT (aircraft_key) DO UPDATE SET payload = EXCLUDED.payload, updated_at = NOW()`,
    [AIRCRAFT_STATUS_KEY, JSON.stringify(aircraftOperationalStatus)]
  );
}

async function persistPilotPasskey(passkey) {
  pilotPasskeys.set(passkey.credentialId, passkey);
  if (!bookingPool) return;
  await bookingPool.query(
    `INSERT INTO pilot_passkeys (id, profile_role, profile_name, credential_id, public_key, counter, transports, created_at, last_used_at)
     VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9)
     ON CONFLICT (credential_id) DO UPDATE SET
       profile_role = EXCLUDED.profile_role,
       profile_name = EXCLUDED.profile_name,
       public_key = EXCLUDED.public_key,
       counter = EXCLUDED.counter,
       transports = EXCLUDED.transports,
       last_used_at = EXCLUDED.last_used_at`,
    [
      passkey.id,
      passkey.profileRole,
      passkey.profileName,
      passkey.credentialId,
      passkey.publicKey,
      passkey.counter,
      JSON.stringify(passkey.transports || []),
      passkey.createdAt || new Date().toISOString(),
      passkey.lastUsedAt || null
    ]
  );
}

async function removePilotPasskey(credentialId) {
  pilotPasskeys.delete(credentialId);
  if (!bookingPool) return;
  await bookingPool.query('DELETE FROM pilot_passkeys WHERE credential_id = $1', [credentialId]);
}

async function addBookingTimelineEvent(requestId, type, note = '', actor = 'SYSTEM') {
  const item = { id: `TML-${randomUUID().slice(0, 8).toUpperCase()}`, type, note, actor, createdAt: new Date().toISOString() };
  const items = bookingTimeline.get(requestId) || [];
  items.push(item);
  bookingTimeline.set(requestId, items);
  if (bookingPool) {
    await bookingPool.query(
      'INSERT INTO booking_timeline (id, request_id, event_type, note, actor, created_at) VALUES ($1, $2, $3, $4, $5, $6)',
      [item.id, requestId, item.type, item.note, item.actor, item.createdAt]
    );
  }
  return item;
}

async function sendBookingEmail({ to, subject, text, html = '' }) {
  const endpoint = String(process.env.GOOGLE_APPS_SCRIPT_EMAIL_URL || '').trim();
  const secret = String(process.env.GOOGLE_APPS_SCRIPT_EMAIL_SECRET || '').trim();
  if (!endpoint || !secret || !to) return false;

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15000);
  try {
    const response = await fetch(endpoint, {
      method: 'POST',
      headers: { 'Content-Type': 'text/plain;charset=utf-8' },
      body: JSON.stringify({ secret, to, subject, text, html }),
      signal: controller.signal
    });
    const responseText = await response.text();
    let result = {};
    try {
      result = JSON.parse(responseText);
    } catch {
      // The diagnostic below makes a misconfigured Google Apps Script deployment visible in Render logs.
    }
    if (!response.ok || !result.ok) {
      const detail = result.error || responseText.replace(/\s+/g, ' ').slice(0, 180) || `HTTP ${response.status}`;
      throw new Error(`EMAIL RELAY FAILED ${response.status}: ${detail}`);
    }
    return true;
  } finally {
    clearTimeout(timeout);
  }
}

async function notifyPilotOfBooking(request) {
  const recipient = String(process.env.PILOT_NOTIFICATION_EMAIL || '').trim();
  return sendBookingEmail({
    to: recipient,
    subject: `New private flight request ${request.id}`,
    text: [
      `Reference: ${request.id}`,
      `Route: ${request.depName || request.dep} to ${request.arrName || request.arr}`,
      `Departure: ${request.requestDate} ${request.requestTime}`,
      `Passengers: ${request.seats}`,
      `Status: ${request.status}`,
      '',
      'Open Booking Operations to review the request.'
    ].join('\n')
  });
}

function emailPassengerNames(request) {
  const passengers = getRequestPassengers(request).filter(passenger => passenger.name);
  const names = passengers.map(passenger => {
    const title = String(passenger.title || '').trim().toUpperCase();
    const prefix = title === 'MR' ? 'Mr.' : title === 'MS' ? 'Ms.' : title === 'DR' ? 'Dr.' : '';
    return `${prefix ? `${prefix} ` : ''}${passenger.name}`.trim();
  });
  if (!names.length) return 'Private Flight Guest';
  if (names.length === 1) return names[0];
  if (names.length === 2) return `${names[0]} and ${names[1]}`;
  return `${names.slice(0, -1).join(', ')}, and ${names.at(-1)}`;
}

function emailPassengerName(passenger) {
  const title = String(passenger?.title || '').trim().toUpperCase();
  const prefix = title === 'MR' ? 'Mr.' : title === 'MS' ? 'Ms.' : title === 'DR' ? 'Dr.' : '';
  const name = String(passenger?.name || '').trim();
  return `${prefix ? `${prefix} ` : ''}${name || 'Private Flight Guest'}`.trim();
}

function passengerEmailGroups(request) {
  const groups = new Map();
  getRequestPassengers(request).forEach(passenger => {
    const email = String(passenger.email || '').trim();
    if (!email || !email.includes('@')) return;
    const key = email.toLowerCase();
    if (!groups.has(key)) groups.set(key, { email, passengers: [] });
    groups.get(key).passengers.push(passenger);
  });

  const bookingEmail = String(request.email || '').trim();
  if (!groups.size && bookingEmail.includes('@')) {
    groups.set(bookingEmail.toLowerCase(), { email: bookingEmail, passengers: [] });
  }
  return [...groups.values()];
}

function normalizeAdditionalEmailContacts(input) {
  const raw = Array.isArray(input) ? input.join(',') : String(input || '');
  const emails = raw
    .split(/[,\s;]+/)
    .map(item => item.trim())
    .filter(Boolean);
  const unique = [];
  const seen = new Set();
  for (const email of emails) {
    const lower = email.toLowerCase();
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email) || seen.has(lower)) continue;
    seen.add(lower);
    unique.push(email);
  }
  return unique.slice(0, 8);
}

function bookingEmailGroups(request) {
  const groups = new Map();
  passengerEmailGroups(request).forEach(group => groups.set(group.email.toLowerCase(), group));
  normalizeAdditionalEmailContacts(request.additionalEmailContacts).forEach(email => {
    const key = email.toLowerCase();
    if (!groups.has(key)) groups.set(key, { email, passengers: [], additionalContact: true });
  });
  const payerEmail = String(request.reimbursementStatement?.payerEmail || '').trim();
  if (payerEmail && /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(payerEmail)) {
    const key = payerEmail.toLowerCase();
    if (!groups.has(key)) groups.set(key, {
      email: payerEmail,
      passengers: [],
      additionalContact: true,
      payerContact: true
    });
  }
  return [...groups.values()];
}

function groupGreeting(group) {
  if (group.payerContact && !group.passengers?.length) return 'Private Flight Payer';
  if (group.additionalContact && !group.passengers?.length) return 'Private Flight Contact';
  const names = group.passengers.map(emailPassengerName);
  if (!names.length) return 'Private Flight Guest';
  if (names.length === 1) return names[0];
  if (names.length === 2) return `${names[0]} and ${names[1]}`;
  return `${names.slice(0, -1).join(', ')}, and ${names.at(-1)}`;
}

function emailDate(value) {
  const date = new Date(`${value || ''}T12:00:00`);
  return Number.isNaN(date.getTime())
    ? (value || 'To be confirmed')
    : new Intl.DateTimeFormat('en-GB', { day: 'numeric', month: 'long', year: 'numeric' }).format(date);
}

function emailAirportLocation(request) {
  if (request.dep === 'EFHV') {
    return ['Hyvinkää Aerodrome', 'Lentokentäntie 50', '05820 Hyvinkää', 'Finland'];
  }
  const airport = bookingAirports.find(item => item.icao === request.dep);
  return [boardingPassGate(request.dep), airport?.name || request.depName || request.dep, airport?.country || 'Finland'];
}

function escapeEmailHtml(value) {
  return String(value ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function emailFlightTime(request) {
  const time = estimateBoardingPassFlightTime(request.dep, request.arr);
  const match = String(time).match(/^(\d{2})\.(\d{2})$/);
  return match ? `${match[1]}H ${match[2]}M` : time;
}

function emailPriceSummary(request) {
  const perPassenger = request.costPerSeatEur;
  const total = request.estimatedTotalEur;
  if (typeof perPassenger === 'number' && typeof total === 'number') {
    const seats = Math.max(1, Number(request.seats || 1));
    const prefix = String(request.priceNote || '').includes('ESTIMATED') ? 'Approx. ' : '';
    return `${prefix}€${total} (${seats} PAX)`;
  }
  return String(total || perPassenger || 'Price determined by request');
}

function privateFlightEmailHtml({ status, reference, greeting, intro, details, sections = [], closing = [] }) {
  const navy = '#031c45';
  const paper = '#ffffff';
  const operationNotice = `<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="margin-top:22px;border-collapse:collapse"><tr><td bgcolor="#f3f5f7" style="padding:12px 14px;border-left:3px solid ${navy};color:${navy};font-size:11px;line-height:1.55"><strong style="color:${navy}">PRIVATE NCO OPERATION</strong><br>This is a private, non-commercial NCO flight and remains subject to pilot decision and operational confirmation.</td></tr></table>`;
  const confidentiality = `<table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="margin-top:22px;border-collapse:collapse"><tr><td bgcolor="#fff5f5" style="padding:12px 14px;border:1px solid #b42318;color:#8f1712;font-size:11px;line-height:1.55"><strong>CONFIDENTIAL PASSENGER INFORMATION</strong><br>This email and any linked flight information may contain sensitive passenger data. It is intended only for the named recipient and must not be shared, copied, or misused.</td></tr></table>`;
  const detailRows = details.map(([label, value]) => `
    <tr><td bgcolor="${paper}" style="padding:10px 0;border-bottom:1px solid #d5d8dc;width:42%;font-weight:700;color:${navy}">${escapeEmailHtml(label)}</td><td bgcolor="${paper}" style="padding:10px 0;border-bottom:1px solid #d5d8dc;color:${navy}">${escapeEmailHtml(value)}</td></tr>`).join('');
  const sectionHtml = sections.map(section => `
    <table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="margin:24px 0;border-collapse:collapse"><tr><td bgcolor="${navy}" style="padding:9px 13px;border:1px solid ${navy};color:#ffffff;font-size:13px;font-weight:700;letter-spacing:.08em">${escapeEmailHtml(section.title)}</td></tr><tr><td bgcolor="${paper}" style="padding:10px 0;color:${navy}">${section.html || (section.lines || []).map(line => `<p style="margin:8px 0;line-height:1.6;color:${navy}">${escapeEmailHtml(line)}</p>`).join('')}</td></tr></table>`).join('');
  return `<!doctype html><html><head><style>@font-face{font-family:'Computer Says No';src:url('${PUBLIC_SITE_URL}/fonts/computer-says-no.woff2') format('woff2');font-weight:700;font-style:normal}</style></head><body bgcolor="#ffffff" style="margin:0;padding:0;background-color:#ffffff;font-family:'Courier New',Courier,monospace;color:${navy}">
    <table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" bgcolor="#ffffff" style="width:100%;background-color:#ffffff;border-collapse:collapse"><tr><td align="center" bgcolor="#ffffff" style="padding:24px 12px;background-color:#ffffff">
      <table role="presentation" width="680" cellspacing="0" cellpadding="0" border="0" bgcolor="#ffffff" style="width:100%;max-width:680px;background-color:#ffffff;border:2px solid ${navy};border-collapse:collapse">
        <tr><td bgcolor="#ffffff" style="padding:20px 28px;background-color:#ffffff;border-bottom:2px solid ${navy}">
          <img src="${PUBLIC_SITE_URL}/nga-private-aviation-logo.png" alt="NGA Private Aviation" width="154" style="display:block;width:154px;max-width:100%;height:auto;border:0;margin:0 0 15px" />
          <div style="font-size:12px;letter-spacing:.12em;color:${navy}">NGA PRIVATE AVIATION</div>
          <div style="margin-top:8px;font-family:'Computer Says No','Courier New',Courier,monospace;font-size:26px;font-weight:700;line-height:1;color:${navy}">${escapeEmailHtml(status)}</div>
          <div style="margin-top:13px;color:${navy};font-family:'Computer Says No','Courier New',Courier,monospace;font-size:18px;font-weight:700;line-height:1.1">REFERENCE ${escapeEmailHtml(reference)}</div>
        </td></tr>
        <tr><td bgcolor="#ffffff" style="padding:28px;background-color:#ffffff">
          <p style="margin:0 0 18px;font-size:16px;line-height:1.5;color:${navy}">Dear <strong>${escapeEmailHtml(greeting)},</strong></p>
          <p style="margin:0 0 22px;line-height:1.65;color:${navy}">${escapeEmailHtml(intro)}</p>
          <table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" bgcolor="#ffffff" style="width:100%;background-color:#ffffff;border-collapse:collapse;font-size:14px">${detailRows}</table>
          ${sectionHtml}
          ${closing.map(line => `<p style="margin:6px 0;line-height:1.5;color:${navy}">${escapeEmailHtml(line)}</p>`).join('')}
          ${operationNotice}
          ${confidentiality}
        </td></tr>
      </table>
    </td></tr></table>
  </body></html>`;
}

function requestReceivedEmailHtml({ reference, greeting, details }) {
  const navy = '#031c45';
  const lines = details.map(([label, value]) => `<tr><td bgcolor="#ffffff" style="padding:11px 0;border-bottom:1px solid #d5d8dc;color:${navy};font-size:11px;letter-spacing:.06em;text-transform:uppercase">${escapeEmailHtml(label)}</td><td align="right" bgcolor="#ffffff" style="padding:11px 0;border-bottom:1px solid #d5d8dc;color:${navy};font-size:13px;font-weight:700;line-height:1.35;text-transform:uppercase">${escapeEmailHtml(value)}</td></tr>`).join('');
  return `<!doctype html><html><head><style>@font-face{font-family:'Computer Says No';src:url('${PUBLIC_SITE_URL}/fonts/computer-says-no.woff2') format('woff2');font-weight:700;font-style:normal}</style></head><body bgcolor="#ffffff" style="margin:0;padding:0;background-color:#ffffff;font-family:'Courier New',Courier,monospace;color:${navy}">
    <table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" bgcolor="#ffffff" style="width:100%;background-color:#ffffff"><tr><td align="center" bgcolor="#ffffff" style="padding:24px 12px;background-color:#ffffff">
      <table role="presentation" width="720" cellspacing="0" cellpadding="0" border="0" bgcolor="#ffffff" style="width:100%;max-width:720px;background-color:#ffffff;border:2px solid ${navy};border-collapse:collapse">
        <tr><td bgcolor="#ffffff" style="padding:20px;background-color:#ffffff">
          <img src="${PUBLIC_SITE_URL}/nga-private-aviation-logo.png" alt="NGA Private Aviation" width="154" style="display:block;width:154px;max-width:100%;height:auto;border:0;margin:0 0 15px" />
          <div style="color:${navy};font-size:11px;letter-spacing:.08em;text-transform:uppercase">Private Flight</div>
          <div style="margin:10px 0 14px;color:${navy};font-family:'Computer Says No','Courier New',Courier,monospace;font-size:26px;font-weight:700;line-height:1;text-transform:uppercase">REQUEST RECEIVED</div>
          <p style="margin:0;color:${navy};font-size:12px;line-height:1.55;text-transform:uppercase">Your flight request is with the flight team. A pilot will review the route, aircraft, weather, and loading before confirmation.</p>
          <div style="margin:16px 0;padding:10px 12px;border:1px solid ${navy};color:${navy};font-family:'Computer Says No','Courier New',Courier,monospace;font-size:19px;font-weight:700;line-height:1">REFERENCE ${escapeEmailHtml(reference)}</div>
          <p style="margin:0 0 14px;color:${navy};font-size:14px;line-height:1.5">Dear <strong>${escapeEmailHtml(greeting)},</strong></p>
          <table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" bgcolor="#ffffff" style="width:100%;background-color:#ffffff;border-collapse:collapse">${lines}</table>
          <div style="margin-top:16px;padding:12px 14px;border-left:3px solid ${navy};background-color:#f3f5f7;color:${navy};font-size:11px;line-height:1.55"><strong style="color:${navy}">PRIVATE NCO OPERATION</strong><br>This is a private, non-commercial NCO flight and remains subject to pilot decision and operational confirmation.</div>
          <table role="presentation" width="100%" cellspacing="0" cellpadding="0" border="0" style="margin-top:16px;width:100%;border-top:1px solid #d5d8dc;border-collapse:collapse">
            <tr><td style="padding:10px 0 10px 12px;border-left:2px solid ${navy};color:${navy};font-size:12px;text-transform:uppercase"><strong>Request received</strong><br><span style="color:${navy}">Your flight details have been received.</span></td></tr>
            <tr><td style="padding:10px 0 10px 12px;border-left:2px solid #c5c9ce;color:${navy};font-size:12px;text-transform:uppercase"><strong>Pilot and operations review</strong><br><span style="color:${navy}">Route, weather, aircraft, and loading are checked.</span></td></tr>
            <tr><td style="padding:10px 0 10px 12px;border-left:2px solid #c5c9ce;color:${navy};font-size:12px;text-transform:uppercase"><strong>Payment instructions after approval</strong><br><span style="color:${navy}">A Reimbursement Statement is issued once confirmed.</span></td></tr>
            <tr><td style="padding:10px 0 10px 12px;border-left:2px solid #c5c9ce;color:${navy};font-size:12px;text-transform:uppercase"><strong>Final flight confirmation</strong><br><span style="color:${navy}">Passenger passes and final details are sent by email.</span></td></tr>
          </table>
          <div style="margin-top:16px;padding:11px 13px;border:1px solid ${navy};color:${navy};font-size:12px;line-height:1.55"><strong style="color:${navy}">PAYMENT TERMS</strong><br>Once the flight is confirmed, a Reimbursement Statement will be issued. Payment is due no later than 48 hours before scheduled departure unless operations agrees otherwise. If payment is not received by then, the booking may be cancelled.</div>
          <p style="margin:18px 0 0;color:${navy};font-size:12px;line-height:1.55">Best regards,<br><strong>NGA Private Aviation Team</strong><br><a href="mailto:info.ngaprivateaviation@gmail.com" style="color:#007aff;text-decoration:underline">info.ngaprivateaviation@gmail.com</a></p>
          <div style="margin-top:16px;padding:12px 14px;border:1px solid #b42318;background-color:#fff5f5;color:#8f1712;font-size:11px;line-height:1.55"><strong>CONFIDENTIAL PASSENGER INFORMATION</strong><br>This email and any linked flight information may contain sensitive passenger data. It is intended only for the named recipient and must not be shared, copied, or misused.</div>
        </td></tr>
      </table>
    </td></tr></table>
  </body></html>`;
}

function passengerPassLinks(request) {
  return getRequestPassengers(request)
    .filter(passenger => passenger.boardingPassToken)
    .map(passenger => `${passenger.name || `Passenger ${passenger.number || 1}`}: ${PUBLIC_SITE_URL}/private-flight-information-pass/${encodeURIComponent(request.id)}/${passenger.boardingPassToken}`);
}

function passengerPassItems(request) {
  return getRequestPassengers(request)
    .filter(passenger => passenger.boardingPassToken)
    .map(passenger => ({
      number: passenger.number,
      label: passenger.name || `Passenger ${passenger.number || 1}`,
      email: passenger.email || '',
      url: `${PUBLIC_SITE_URL}/private-flight-information-pass/${encodeURIComponent(request.id)}/${passenger.boardingPassToken}`
    }));
}

function privateFlightAgreementItems(request) {
  return getRequestPassengers(request)
    .filter(passenger => passenger.agreementToken)
    .map(passenger => ({
      number: passenger.number,
      label: passenger.name || `Passenger ${passenger.number || 1}`,
      email: passenger.email || '',
      url: `${PUBLIC_SITE_URL}/private-flight-agreement/${encodeURIComponent(request.id)}/${passenger.agreementToken}`,
      signedAt: passenger.agreementSignedAt || ''
    }));
}

function reimbursementStatementPublicUrl(request) {
  if (!request?.reimbursementStatement || !request?.reimbursementStatementToken) return '';
  return `${PUBLIC_SITE_URL}/private-flight-reimbursement-statement/${encodeURIComponent(request.id)}/${request.reimbursementStatementToken}`;
}

function bookingPaymentUrl(request) {
  const template = String(process.env.BOOKING_PAYMENT_URL || '').trim();
  if (!template.startsWith('https://')) return '';
  const paymentReference = request?.reimbursementStatement?.paymentReference || request?.id || '';
  return template
    .replaceAll('{reference}', encodeURIComponent(request?.id || ''))
    .replaceAll('{payment_reference}', encodeURIComponent(paymentReference));
}

function proposedTimeLabel(proposal) {
  if (!proposal?.date || !proposal?.time) return 'To be confirmed';
  return `${emailDate(proposal.date)} at ${formatBoardingPassTime(proposal.time)} Local Time`;
}

function timeProposalResponseUrl(request, action) {
  if (!request?.timeProposal?.token) return '';
  return `${PUBLIC_SITE_URL}/private-flight-time-proposal/${encodeURIComponent(request.id)}/${request.timeProposal.token}/${action}`;
}

async function notifyBookerOfTimeProposal(request) {
  const proposal = request.timeProposal;
  if (!proposal?.token) return 0;
  const acceptUrl = timeProposalResponseUrl(request, 'accept');
  const denyUrl = timeProposalResponseUrl(request, 'deny');
  const currentTime = `${emailDate(request.requestDate)} at ${formatBoardingPassTime(request.requestTime)} Local Time`;
  const proposedTime = proposedTimeLabel(proposal);
  const details = [
    ['Route', `${boardingPassAirportLabel(request.dep, request.depName)} - ${boardingPassAirportLabel(request.arr, request.arrName)}`],
    ['Current requested departure', currentTime],
    ['Proposed new departure', proposedTime],
    ['Reason', proposal.note || 'Operational timing adjustment'],
    ['Reference', request.id]
  ];
  const responseHtml = `
    <p style="margin:10px 0 14px;line-height:1.6;color:#031c45">Please review the proposed departure time below. You can accept it or decline it and add a short message for operations.</p>
    <p style="margin:16px 0">
      <a href="${escapeEmailHtml(acceptUrl)}" style="display:inline-block;background:#0f7b42;color:#ffffff;text-decoration:none;font-weight:700;padding:12px 18px;border-radius:3px;margin:0 8px 8px 0">ACCEPT NEW TIME</a>
      <a href="${escapeEmailHtml(denyUrl)}" style="display:inline-block;background:#b42318;color:#ffffff;text-decoration:none;font-weight:700;padding:12px 18px;border-radius:3px;margin:0 0 8px">DECLINE NEW TIME</a>
    </p>
    <p style="margin:10px 0;line-height:1.55;color:#031c45">After opening either link, you may add a message for the flight team before submitting your response.</p>`;

  const groups = bookingEmailGroups(request);
  await Promise.all(groups.map(group => sendBookingEmail({
    to: group.email,
    subject: `Departure time proposal / ${request.id}`,
    text: [
      `Dear ${groupGreeting(group)},`,
      '',
      'Operations would like to propose a new departure time for your private flight request.',
      '',
      `Reference: ${request.id}`,
      `Route: ${details[0][1]}`,
      `Current requested departure: ${currentTime}`,
      `Proposed new departure: ${proposedTime}`,
      `Reason: ${proposal.note || 'Operational timing adjustment'}`,
      '',
      `Accept new time: ${acceptUrl}`,
      `Decline new time: ${denyUrl}`,
      '',
      'You can add a short message for operations after opening either link.',
      '',
      'Best regards,',
      'NGA Private Aviation Team',
      'info.ngaprivateaviation@gmail.com'
    ].join('\n'),
    html: privateFlightEmailHtml({
      status: 'NEW TIME PROPOSED',
      reference: request.id,
      greeting: groupGreeting(group),
      intro: 'Operations would like to propose a new departure time for your private flight request.',
      details,
      sections: [{ title: 'PASSENGER RESPONSE REQUIRED', html: responseHtml }],
      closing: ['Best regards,', 'NGA Private Aviation Team', 'info.ngaprivateaviation@gmail.com']
    })
  })));
  return groups.length;
}

async function notifyBookerOfBooking(request) {
  const details = [
    ['Route', `${boardingPassAirportLabel(request.dep, request.depName)} - ${boardingPassAirportLabel(request.arr, request.arrName)}`],
    ['Date', emailDate(request.requestDate)],
    ['Requested departure', `${formatBoardingPassTime(request.requestTime)} Local Time`],
    ['Estimated flight time', emailFlightTime(request)],
    ['Passengers', request.seats],
    ['Baggage', boardingPassBaggage(request)],
    ['Price estimate', emailPriceSummary(request)]
  ];
  const groups = bookingEmailGroups(request);
  await Promise.all(groups.map(group => sendBookingEmail({
    to: group.email,
    subject: `Private flight request received / ${request.id}`,
    text: [
      `Dear ${groupGreeting(group)},`,
      '',
      'Thank you for your private flight request. Our operations team has received it and will contact you as soon as possible after pilot and operational review.',
      '',
      'REQUESTED FLIGHT DETAILS',
      `Booking reference: ${request.id}`,
      `Route: ${details[0][1]}`,
      `Date: ${emailDate(request.requestDate)}`,
      `Requested departure: ${formatBoardingPassTime(request.requestTime)} Local Time`,
      `Estimated flight time: ${emailFlightTime(request)}`,
      `Passengers: ${request.seats}`,
      `Baggage: ${boardingPassBaggage(request)}`,
      `Price estimate: ${emailPriceSummary(request)}`,
      '',
      'This is a request only and is not a flight confirmation. A pilot will review the route, weather, aircraft availability, loading, and operational requirements before confirming the flight.',
      'Once the flight is confirmed, a Reimbursement Statement will be issued. Payment is due no later than 48 hours before scheduled departure unless operations agrees otherwise. If payment is not received by then, the booking may be cancelled.',
      '',
      'Best regards,',
      'NGA Private Aviation Team',
      'info.ngaprivateaviation@gmail.com'
    ].join('\n'),
    html: requestReceivedEmailHtml({
      reference: request.id,
      greeting: groupGreeting(group),
      details
    })
  })));
  return groups.length;
}

async function notifyBookerOfApproval(request) {
  const groups = bookingEmailGroups(request);
  const allPassItems = passengerPassItems(request);
  const allAgreementItems = privateFlightAgreementItems(request);
  const reimbursementUrl = reimbursementStatementPublicUrl(request);
  const requestedPaymentContact = String(request.reimbursementStatement?.payerEmail || request.email || '').trim().toLowerCase();
  const paymentContactEmail = groups.some(group => group.email.toLowerCase() === requestedPaymentContact)
    ? requestedPaymentContact
    : String(groups[0]?.email || '').trim().toLowerCase();
  const details = [
    ['Route', `${boardingPassAirportLabel(request.dep, request.depName)} - ${boardingPassAirportLabel(request.arr, request.arrName)}`],
    ['Date', emailDate(request.requestDate)],
    ['Boarding time', `${boardingPassBoardingTime(request.requestTime)} Local Time`],
    ['Scheduled departure', `${formatBoardingPassTime(request.requestTime)} Local Time`],
    ['Aircraft', PUBLIC_AIRCRAFT_TYPE],
    ['Total price', emailPriceSummary(request)]
  ];
  await Promise.all(groups.map(group => {
    const passengerNumbers = new Set(group.passengers.map(passenger => passenger.number));
    const passItems = allPassItems.filter(item => passengerNumbers.has(item.number));
    const agreementItems = allAgreementItems.filter(item => passengerNumbers.has(item.number));
    const passLinks = passItems.map(item => `${item.label}: ${item.url}`);
    const isPaymentContact = group.email.toLowerCase() === paymentContactEmail;
    const passHtml = passItems.length
      ? passItems.map(item => `<p style="margin:10px 0 6px;color:#031c45"><strong>${escapeEmailHtml(item.label)}</strong><br><a href="${escapeEmailHtml(item.url)}" style="display:inline-block;margin-top:5px;color:#b42318;font-weight:700;text-decoration:underline;letter-spacing:.02em">FLIGHT INFORMATION PASS / OPEN HERE</a></p>`).join('')
      : '<p style="margin:8px 0;line-height:1.55;color:#031c45">Passenger passes will be issued by operations shortly.</p>';
    const documentHtml = agreementItems.length
      ? agreementItems.map(item => `<p style="margin:10px 0;color:#031c45"><strong>${escapeEmailHtml(item.label)}</strong><br><a href="${escapeEmailHtml(item.url)}" style="display:inline-block;margin-top:5px;color:#007aff;font-weight:700;text-decoration:underline">OPEN PRIVATE FLIGHT AGREEMENT</a> <span style="color:#b42318;font-weight:700">(E-SIGNATURE REQUIRED)</span></p>`).join('')
      : '<p style="margin:8px 0;color:#031c45">Private Flight Agreement: to be provided by operations.</p>';
    const paymentTermsHtml = isPaymentContact
      ? [
        '<p style="margin:8px 0;line-height:1.6;color:#031c45">Payment is due no later than 48 hours before scheduled departure unless operations agrees otherwise. If payment is not received by then, the booking may be cancelled.</p>',
        reimbursementUrl
          ? `<p style="margin:12px 0 0"><a href="${escapeEmailHtml(reimbursementUrl)}" style="color:#007aff;font-weight:700;text-decoration:underline">OPEN REIMBURSEMENT STATEMENT</a> <span style="color:#b42318;font-weight:700">(PAYMENT REQUIRED)</span></p>`
          : '<p style="margin:12px 0 0;color:#031c45">Reimbursement Statement: to be provided by operations.</p>'
      ].join('')
      : '<p style="margin:8px 0;line-height:1.6;color:#031c45">Payment arrangements for this booking are coordinated with the lead booking contact. Please complete your own Private Flight Agreement before the flight.</p>';
    return sendBookingEmail({
      to: group.email,
      subject: `Flight confirmed / ${request.id}`,
      text: [
        `Dear ${groupGreeting(group)},`,
        '',
        'We are pleased to confirm that your private flight request has been approved, subject to normal day-of-flight weather and operational checks.',
        '',
        'DEPARTURE DETAILS',
        `Route: ${details[0][1]}`,
        `Date: ${emailDate(request.requestDate)}`,
        `Boarding time: ${boardingPassBoardingTime(request.requestTime)} Local Time`,
        `Scheduled departure: ${formatBoardingPassTime(request.requestTime)} Local Time`,
        `Aircraft: ${details[4][1]}`,
        `Total price: ${emailPriceSummary(request)}`,
        '',
        'AIRPORT LOCATION',
        ...emailAirportLocation(request),
        '',
        'Please arrive no later than the boarding time and bring a valid form of identification. Keep your mobile phone available for any operational update, and have baggage ready for loading on arrival.',
        '',
        'YOUR FLIGHT INFORMATION PASS',
        ...(passLinks.length ? passLinks : ['Passenger passes will be issued by operations shortly.']),
        '',
        'YOUR PASSENGER DOCUMENTATION',
        ...(agreementItems.length ? agreementItems.map(item => `Private Flight Agreement / ${item.label} (E-SIGNATURE REQUIRED): ${item.url}`) : ['Private Flight Agreement: to be provided by operations.']),
        '',
        'PAYMENT TERMS',
        ...(isPaymentContact
          ? [
            'A Reimbursement Statement will be issued for this confirmed flight. Payment is due no later than 48 hours before scheduled departure unless operations agrees otherwise. If payment is not received by then, the booking may be cancelled.',
            reimbursementUrl ? `Open Reimbursement Statement (PAYMENT REQUIRED): ${reimbursementUrl}` : 'Reimbursement Statement: to be provided by operations.'
          ]
          : ['Payment arrangements for this booking are coordinated with the lead booking contact. Please complete your own Private Flight Agreement before the flight.']),
        '',
        'BAGGAGE AND ITEMS ON BOARD',
        'Personal bags, electronics, medication, and normal personal items may be carried subject to pilot approval. Do not bring weapons, explosives, flammable liquids or gases, dangerous goods, or undeclared lithium batteries.',
        '',
        'Please notify us as soon as possible if your plans or baggage change, or if you expect to arrive late.',
        '',
        'Best regards,',
        'NGA Private Aviation Team',
        'info.ngaprivateaviation@gmail.com'
      ].join('\n'),
      html: privateFlightEmailHtml({
        status: 'FLIGHT CONFIRMED',
        reference: request.id,
        greeting: groupGreeting(group),
        intro: 'We are pleased to confirm that your private flight request has been approved, subject to normal day-of-flight weather and operational checks.',
        details,
        sections: [
          { title: 'AIRPORT LOCATION', lines: emailAirportLocation(request) },
          { title: 'YOUR FLIGHT INFORMATION PASS', html: passHtml },
          { title: 'YOUR PASSENGER DOCUMENTATION', html: documentHtml },
          { title: 'PAYMENT TERMS', html: paymentTermsHtml },
          { title: 'BAGGAGE AND ITEMS ON BOARD', lines: ['Personal bags, electronics, medication, and normal personal items may be carried subject to pilot approval. Do not bring weapons, explosives, flammable liquids or gases, dangerous goods, or undeclared lithium batteries.'] },
          { title: 'BOARDING REMINDER', lines: ['Please arrive no later than the boarding time and bring a valid form of identification. Keep your mobile phone available for any operational update, and have baggage ready for loading on arrival.'] }
        ],
        closing: ['Best regards,', 'NGA Private Aviation Team', 'info.ngaprivateaviation@gmail.com']
      })
    });
  }));
  return groups.length;
}

async function deliverBookingNotifications(request) {
  try {
    if (await notifyPilotOfBooking(request)) {
      await addBookingTimelineEvent(request.id, 'PILOT EMAIL NOTIFICATION', 'New booking notification sent.');
    }
  } catch (err) {
    console.error('BOOKING EMAIL:', err.message);
  }
  try {
    const recipientCount = await notifyBookerOfBooking(request);
    if (recipientCount) {
      await addBookingTimelineEvent(request.id, 'PASSENGER EMAIL NOTIFICATION', `Booking receipt sent to ${recipientCount} passenger email${recipientCount === 1 ? '' : 's'}.`);
    }
  } catch (err) {
    console.error('BOOKER EMAIL:', err.message);
  }
}

async function deliverApprovalNotification(request) {
  try {
    const recipientCount = await notifyBookerOfApproval(request);
    if (recipientCount) {
      request.confirmationEmailSentAt = new Date().toISOString();
      await persistBookingRequest(request);
      await addBookingTimelineEvent(request.id, 'FLIGHT CONFIRMATION EMAIL', `Passenger flight confirmation and individual agreement links sent to ${recipientCount} passenger email${recipientCount === 1 ? '' : 's'}.`);
    }
  } catch (err) {
    console.error('CONFIRMATION EMAIL:', err.message);
  }
}

const bookingAirports = [
  { icao: HELSINKI_CITY_SIGHTSEEING_CODE, short: 'HKI', name: 'Helsinki City sightseeing', city: 'Helsinki City sightseeing', country: 'Finland', type: 'scenic experience', lat: 60.1699, lon: 24.9384 },
  { icao: 'EFHK', short: 'HEL', name: 'Helsinki-Vantaa', city: 'Helsinki-Vantaa', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 60.3172, lon: 24.9633 },
  { icao: 'EFHA', short: 'KEV', name: 'Halli', city: 'Halli', country: 'Finland', type: 'GA / military', network: 'Finavia', lat: 61.8560, lon: 24.7867 },
  { icao: 'EFIV', short: 'IVL', name: 'Ivalo', city: 'Ivalo', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 68.6073, lon: 27.4053 },
  { icao: 'EFJO', short: 'JOE', name: 'Joensuu', city: 'Joensuu', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 62.6629, lon: 29.6075 },
  { icao: 'EFJY', short: 'JYV', name: 'Jyväskylä', city: 'Jyväskylä', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 62.3995, lon: 25.6783 },
  { icao: 'EFKI', short: 'KAJ', name: 'Kajaani', city: 'Kajaani', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 64.2855, lon: 27.6924 },
  { icao: 'EFKE', short: 'KEM', name: 'Kemi-Tornio', city: 'Kemi-Tornio', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 65.7787, lon: 24.5821 },
  { icao: 'EFKT', short: 'KTT', name: 'Kittilä', city: 'Kittilä', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 67.7010, lon: 24.8468 },
  { icao: 'EFKK', short: 'KOK', name: 'Kokkola-Pietarsaari', city: 'Kokkola-Pietarsaari', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 63.7212, lon: 23.1431 },
  { icao: 'EFKU', short: 'KUO', name: 'Kuopio', city: 'Kuopio', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 63.0071, lon: 27.7978 },
  { icao: 'EFKS', short: 'KAO', name: 'Kuusamo', city: 'Kuusamo', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 65.9876, lon: 29.2394 },
  { icao: 'EFMA', short: 'MHQ', name: 'Mariehamn', city: 'Mariehamn', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 60.1222, lon: 19.8982 },
  { icao: 'EFOU', short: 'OUL', name: 'Oulu', city: 'Oulu', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 64.9301, lon: 25.3546 },
  { icao: 'EFPO', short: 'POR', name: 'Pori', city: 'Pori', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 61.4617, lon: 21.7999 },
  { icao: 'EFRO', short: 'RVN', name: 'Rovaniemi', city: 'Rovaniemi', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 66.5648, lon: 25.8304 },
  { icao: 'EFSA', short: 'SVL', name: 'Savonlinna', city: 'Savonlinna', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 61.9431, lon: 28.9451 },
  { icao: 'EFTP', short: 'TMP', name: 'Tampere-Pirkkala', city: 'Tampere-Pirkkala', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 61.4141, lon: 23.6044 },
  { icao: 'EFTU', short: 'TKU', name: 'Turku', city: 'Turku', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 60.5141, lon: 22.2628 },
  { icao: 'EFUT', short: 'UTI', name: 'Utti', city: 'Utti', country: 'Finland', type: 'GA / military', network: 'Finavia', lat: 60.8964, lon: 26.9384 },
  { icao: 'EFVA', short: 'VAA', name: 'Vaasa', city: 'Vaasa', country: 'Finland', type: 'controlled', network: 'Finavia', lat: 63.0507, lon: 21.7622 },
  { icao: 'EFHV', short: 'HYV', name: 'Hyvinkaa', city: 'Hyvinkaa', country: 'Finland', type: 'GA / uncontrolled', lat: 60.6544, lon: 24.8811 },
  { icao: 'EFNU', short: 'NUM', name: 'Nummela', city: 'Nummela', country: 'Finland', type: 'GA / uncontrolled', lat: 60.3339, lon: 24.2964 },
  { icao: 'EFPR', short: 'PYT', name: 'Pyhtaa Redstone', city: 'Pyhtaa', country: 'Finland', type: 'GA / uncontrolled', lat: 60.4844, lon: 26.5439 },
  { icao: 'EFHN', short: 'HNK', name: 'Hanko', city: 'Hanko', country: 'Finland', type: 'GA / uncontrolled', lat: 59.8489, lon: 23.0836 },
  { icao: 'EFRY', short: 'RAY', name: 'Rayskala', city: 'Rayskala', country: 'Finland', type: 'GA / uncontrolled', lat: 60.7447, lon: 24.1078 },
  { icao: 'EFLA', short: 'LAH', name: 'Lahti-Vesivehmaa', city: 'Lahti', country: 'Finland', type: 'GA / uncontrolled', lat: 61.1442, lon: 25.6935 },
  { icao: 'EETN', short: 'TLL', name: 'Tallinn', city: 'Tallinn', country: 'Estonia', type: 'controlled', lat: 59.4133, lon: 24.8328 },
  { icao: 'EEKE', short: 'URE', name: 'Kuressaare', city: 'Kuressaare', country: 'Estonia', type: 'regional / GA', lat: 58.2300, lon: 22.5095 },
  { icao: 'ESSB', short: 'BMA', name: 'Stockholm Bromma', city: 'Stockholm', country: 'Sweden', type: 'controlled / GA', lat: 59.3544, lon: 17.9417 }
];

function bookingAirportTimeZone(airportOrIcao) {
  const airport = typeof airportOrIcao === 'string'
    ? bookingAirports.find(item => item.icao === String(airportOrIcao || '').trim().toUpperCase())
    : airportOrIcao;
  if (airport?.timeZone) return airport.timeZone;
  if (airport?.country === 'Finland') return 'Europe/Helsinki';
  if (airport?.country === 'Estonia') return 'Europe/Tallinn';
  if (airport?.country === 'Sweden') return 'Europe/Stockholm';
  const icao = String(airport?.icao || airportOrIcao || '').trim().toUpperCase();
  if (icao.startsWith('EF')) return 'Europe/Helsinki';
  if (icao.startsWith('EE')) return 'Europe/Tallinn';
  if (icao.startsWith('ES')) return 'Europe/Stockholm';
  return 'UTC';
}

function nextBookingReference(depIcao, arrIcao) {
  const dep = bookingAirports.find(airport => airport.icao === depIcao);
  const arr = bookingAirports.find(airport => airport.icao === arrIcao);
  const route = `${dep?.short || depIcao || 'DEP'}-${arr?.short || arrIcao || 'ARR'}`.toUpperCase();
  const prefix = `${route}-`;
  const highest = bookingRequests.reduce((max, request) => {
    if (!String(request.id || '').startsWith(prefix)) return max;
    const sequence = Number(String(request.id).slice(prefix.length));
    return Number.isInteger(sequence) ? Math.max(max, sequence) : max;
  }, 0);
  return `${prefix}${String(highest + 1).padStart(3, '0')}`;
}

function helsinkiFlightDateTime() {
  const parts = new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Europe/Helsinki',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23'
  }).formatToParts(new Date());
  const value = type => parts.find(part => part.type === type)?.value || '';
  return {
    date: `${value('year')}-${value('month')}-${value('day')}`,
    time: `${value('hour')}:${value('minute')}`
  };
}

function nextManualFlightReference() {
  const { date } = helsinkiFlightDateTime();
  const prefix = `OFP-${date.replaceAll('-', '')}-`;
  const highest = bookingRequests.reduce((max, request) => {
    if (!request?.manualFlight || !String(request.id || '').startsWith(prefix)) return max;
    const sequence = Number(String(request.id).slice(prefix.length));
    return Number.isInteger(sequence) ? Math.max(max, sequence) : max;
  }, 0);
  return `${prefix}${String(highest + 1).padStart(3, '0')}`;
}

function createManualFlightFile(req, input = {}) {
  input = input && typeof input === 'object' && !Array.isArray(input) ? input : {};
  const now = helsinkiFlightDateTime();
  const commander = normalizeBookingText(req.pilotSession?.name || 'PILOT COMMANDER', 60).toUpperCase();
  const id = nextManualFlightReference();
  const dep = normalizeIcao(input.dep);
  const arr = normalizeIcao(input.arr);
  const depAirport = bookingAirports.find(airport => airport.icao === dep);
  const arrAirport = bookingAirports.find(airport => airport.icao === arr);
  const requestDate = /^\d{4}-\d{2}-\d{2}$/.test(String(input.requestDate || '')) ? String(input.requestDate) : now.date;
  const requestTime = /^\d{2}:\d{2}$/.test(String(input.requestTime || '')) ? String(input.requestTime) : now.time;
  const flightRules = String(input.flightRules || '').toUpperCase() === 'IFR' ? 'IFR' : 'VFR';
  const estimatedFlightMinutes = Math.max(0, Math.min(1440, Math.round(Number(input.estimatedFlightMinutes) || 0)));
  const defaultRoute = dep && arr ? `${dep} DCT ${arr}` : 'MANUAL OFP';
  const route = normalizeBookingText(input.route || defaultRoute, 240).toUpperCase();
  const title = normalizeBookingText(input.title, 80) || (dep && arr ? `${dep} TO ${arr}` : 'PILOT MANUAL FLIGHT FILE');
  const notes = normalizeBookingText(input.notes, 240);
  return {
    id,
    management: {category: ['operational','private','training'].includes(input.category) ? input.category : 'operational'},
    flightId: `NGA-MNL-${id.slice(4)}`,
    flightTitle: title.toUpperCase(),
    route,
    dep,
    arr,
    depName: depAirport?.name || dep || 'MANUAL DEPARTURE',
    arrName: arrAirport?.name || arr || 'MANUAL DESTINATION',
    aircraft: AIRCRAFT_PROFILE.type,
    costPerSeatEur: 0,
    estimatedTotalEur: 0,
    priceNote: 'PILOT-ONLY OPERATIONAL FILE',
    requestDate,
    requestTime,
    tripType: 'ONE_WAY',
    flightExperience: '',
    scenicVariant: '',
    estimatedFlightMinutes,
    returnDate: '',
    returnTime: '',
    returnPlan: '',
    seats: 0,
    passengers: [],
    name: 'PILOT MANUAL FILE',
    email: '',
    phone: '',
    dob: '',
    weightKg: 0,
    nationalId: '',
    emergencyName: '',
    emergencyPhone: '',
    carryOnBags: 'NO',
    baggageWeightKg: 0,
    bagType: '',
    powerBanks: 'NO',
    seatPreference: '',
    extras: '',
    extrasNotes: '',
    medicalStatus: 'PILOT MANUAL FILE',
    substancesStatus: '',
    flightPurpose: 'PILOT MANUAL OFP',
    scheduleFlexibility: '',
    contractAccepted: false,
    pilotDecision: 'MANUAL',
    paymentStatus: 'N/A',
    status: 'MANUAL',
    manualFlight: true,
    crew: { commander, secondary: 'NONE' },
    message: notes || 'Created from Pilot Ops. This manual flight file has no passenger notification workflow.',
    flightRules,
    createdAt: new Date().toISOString()
  };
}

const BOOKING_TERMINALS = {
  EFHK: 'FINAVIA FBO',
  EETN: 'FBO TALLINN VIP',
  ESSB: 'IFLY FBO'
};

const EUROPE_COUNTRIES = new Set([
  'AL', 'AD', 'AT', 'BE', 'BA', 'BG', 'BY', 'CH', 'CY', 'CZ', 'DE', 'DK', 'EE',
  'ES', 'FI', 'FO', 'FR', 'GB', 'GG', 'GI', 'GR', 'HR', 'HU', 'IE', 'IM', 'IS',
  'IT', 'JE', 'LI', 'LT', 'LU', 'LV', 'MC', 'MD', 'ME', 'MK', 'MT', 'NL', 'NO',
  'PL', 'PT', 'RO', 'RS', 'SE', 'SI', 'SK', 'SM', 'UA', 'VA'
]);

const RUNWAY_IDENT_RE = /^(0?[1-9]|[1-2][0-9]|3[0-6])([LCRT])?$/i;

const AIRCRAFT_WEIGHT_BALANCE_PROFILE = Object.freeze({
  profileVersion: 'NGA-WB-2026-07-16',
  locked: true,
  weightUnits: 'LB',
  armUnits: 'IN',
  basicEmptyWeightLbs: 1727,
  basicEmptyCgIn: 86.32,
  gearRetractionMomentChangeInLb: 819,
  maxZeroFuelWeightLbs: 2650,
  maxRampWeightLbs: 2657,
  maxTakeoffWeightLbs: 2650,
  maxLandingWeightLbs: 2650,
  fuelWeightPerGallonLbs: 6,
  stations: Object.freeze({
    cockpit: Object.freeze({ armIn: 80.5, seats: 2, weightLimitLbs: null }),
    rearSeats: Object.freeze({ armIn: 118.1, seats: 2, weightLimitLbs: null }),
    baggage: Object.freeze({ armIn: 142.8, weightLimitLbs: 200 }),
    fuel: Object.freeze({ armIn: 95, weightLimitLbs: 288, usableGallons: 48 })
  }),
  forwardCgLimits: Object.freeze([
    Object.freeze({ weightLbs: 1400, cgIn: 80 }),
    Object.freeze({ weightLbs: 1800, cgIn: 80 }),
    Object.freeze({ weightLbs: 2300, cgIn: 82 }),
    Object.freeze({ weightLbs: 2650, cgIn: 87.3 })
  ]),
  aftCgLimits: Object.freeze([
    Object.freeze({ weightLbs: 1400, cgIn: 93 }),
    Object.freeze({ weightLbs: 2650, cgIn: 93 })
  ])
});

const AIRCRAFT_PROFILE = {
  registration: 'OH-PMK',
  type: 'Piper PA-28R-200 Arrow II',
  bestGlideSpeedKt: 91,
  bestGlideRatio: 9,
  defaultCruiseAltitudeFt: 8000,
  maxCeilingFt: 17000,
  basicEmptyWeightLbs: AIRCRAFT_WEIGHT_BALANCE_PROFILE.basicEmptyWeightLbs,
  maxTakeoffWeightLbs: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxTakeoffWeightLbs,
  maxLandingWeightLbs: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxLandingWeightLbs,
  maxRampWeightLbs: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxRampWeightLbs,
  fuelType: '100LL',
  startTaxiTakeoffFuelGal: 1.17,
  climbTasKt: 95,
  climbFuelFlowGph: 10,
  climbRateFpm: 600,
  cruiseTasKt: 115,
  cruiseFuelFlowGph: 8,
  descentTasKt: 115,
  descentFuelFlowGph: 8,
  descentRateFpm: 500,
  takeoff: {
    powerSetting: 'FULL',
    ac: 'OFF',
    defaultFlaps: '0°',
    rotatePitch: '7–9° NOSE UP',
    xwindLimitKt: 17,
    limitCode: 'MTOW'
  },
  landing: {
    ac: 'OFF',
    defaultFlaps: 'FULL (40°)',
    braking: 'MAX/MOD/CRM',
    goAroundPower: 'FULL',
    limitCode: 'MLDW'
  }
};

let airportDbCache = {
  data: null,
  loadedAt: 0,
  promise: null
};

let runwayDbCache = {
  data: null,
  loadedAt: 0,
  promise: null
};

let navaidDbCache = {
  data: null,
  loadedAt: 0,
  promise: null
};

const responseCache = new Map();

function getCached(key) {
  const item = responseCache.get(key);
  if (!item) return undefined;

  if (Date.now() > item.expiresAt) {
    responseCache.delete(key);
    return undefined;
  }

  return item.value;
}

function setCached(key, value, ttlMs) {
  responseCache.set(key, {
    value,
    expiresAt: Date.now() + ttlMs
  });
}

function normalizeIcao(input) {
  return String(input || '')
    .trim()
    .toUpperCase()
    .replace(/[^A-Z]/g, '')
    .slice(0, 4);
}

function parseIcaoQuery(input, required = false) {
  const raw = String(input || '').trim().toUpperCase();
  if (!raw && !required) return { valid: true, value: '' };
  return {
    valid: /^[A-Z]{4}$/.test(raw),
    value: raw
  };
}

function normalizeFlight(input) {
  return String(input || '')
    .trim()
    .toUpperCase()
    .replace(/[^A-Z0-9]/g, '')
    .slice(0, 10);
}

function normalizeRoute(input) {
  return String(input || '')
    .trim()
    .toUpperCase()
    .replace(/[^A-Z0-9/ \-]/g, '')
    .replace(/\s+/g, ' ')
    .slice(0, 40);
}

function normalizeRemarks(input) {
  return String(input || '')
    .trim()
    .replace(/\s+/g, ' ')
    .toUpperCase()
    .slice(0, 80);
}

function normalizeHeading(input) {
  const digits = String(input || '').replace(/[^0-9]/g, '').slice(0, 3);
  if (!digits) return null;

  const value = parseInt(digits, 10);
  if (!Number.isFinite(value)) return null;
  if (value < 0 || value > 360) return null;

  return value === 360 ? 0 : value;
}

function normalizeWeight(input) {
  if (input === null || input === undefined || String(input).trim() === '') return null;
  const num = Number(input);
  return Number.isFinite(num) ? Math.round(num) : null;
}

function normalizeDecimal(input, digits = 2) {
  if (input === null || input === undefined || String(input).trim() === '') return null;
  const num = Number(input);
  if (!Number.isFinite(num)) return null;
  const factor = 10 ** digits;
  return Math.round(num * factor) / factor;
}

function parseBoolean(v) {
  return String(v).toLowerCase() === 'true';
}

function parseCookies(req) {
  return String(req.headers.cookie || '')
    .split(';')
    .map(part => part.trim())
    .filter(Boolean)
    .reduce((cookies, part) => {
      const eq = part.indexOf('=');
      if (eq === -1) return cookies;
      cookies[decodeURIComponent(part.slice(0, eq))] = decodeURIComponent(part.slice(eq + 1));
      return cookies;
    }, {});
}

function pilotAccessProfiles() {
  const profiles = [
    {
      code: PILOT_ACCESS_CODE,
      role: 'COMMANDER',
      name: normalizeBookingText(process.env.PILOT_COMMANDER_NAME || 'PILOT COMMANDER', 60).toUpperCase(),
      active: String(process.env.PILOT_COMMANDER_ACTIVE || 'true').toLowerCase() !== 'false'
    }
  ];
  const optionalProfiles = [
    ['PILOT_SECONDARY_CODE', 'PILOT_SECONDARY_NAME', 'PILOT_SECONDARY_ACTIVE', 'SECONDARY', 'SECONDARY PILOT'],
    ['PILOT_DISPATCH_CODE', 'PILOT_DISPATCH_NAME', 'PILOT_DISPATCH_ACTIVE', 'DISPATCH', 'FLIGHT DISPATCH'],
    ['PILOT_VIEWER_CODE', 'PILOT_VIEWER_NAME', 'PILOT_VIEWER_ACTIVE', 'VIEWER', 'OPERATIONS VIEWER']
  ];
  optionalProfiles.forEach(([codeKey, nameKey, activeKey, role, fallbackName]) => {
    const code = String(process.env[codeKey] || '').trim();
    if (!code || profiles.some(profile => profile.code === code)) return;
    profiles.push({
      code,
      role,
      name: normalizeBookingText(process.env[nameKey] || fallbackName, 60).toUpperCase(),
      active: String(process.env[activeKey] || 'true').toLowerCase() !== 'false'
    });
  });
  return profiles;
}

function pilotCapabilities(profile) {
  const role = String(profile?.role || '').toUpperCase();
  const flightCrew = ['COMMANDER', 'SECONDARY'].includes(role);
  const operationsControl = ['COMMANDER', 'DISPATCH'].includes(role);
  return {
    appRole: role === 'DISPATCH' ? 'OPERATIONS' : role === 'COMMANDER' ? 'ADMIN / PILOT' : role === 'VIEWER' ? 'VIEWER' : 'PILOT',
    viewDashboard: true,
    viewFlights: true,
    viewOFP: true,
    viewWeather: true,
    viewPerformance: true,
    viewAircraft: true,
    viewDocuments: true,
    viewLogbook: flightCrew,
    createOFP: flightCrew,
    editOFP: flightCrew,
    recordMovements: flightCrew,
    editLogbook: flightCrew,
    editAircraft: flightCrew,
    manageBookings: operationsControl,
    releaseFlight: role === 'COMMANDER'
  };
}

function webAuthnConfiguration() {
  let publicUrl;
  try {
    publicUrl = new URL(PUBLIC_SITE_URL);
  } catch {
    publicUrl = new URL('https://ngaprivateaviation.com');
  }
  const rpID = String(process.env.WEBAUTHN_RP_ID || publicUrl.hostname).trim().toLowerCase();
  const expectedOrigin = String(process.env.WEBAUTHN_ORIGIN || publicUrl.origin).trim().replace(/\/$/, '');
  return { rpID, expectedOrigin };
}

function clearExpiredPasskeyChallenges() {
  const expiresBefore = Date.now() - WEBAUTHN_CHALLENGE_TTL_MS;
  [passkeyRegistrationChallenges, passkeyAuthenticationChallenges].forEach(store => {
    for (const [id, value] of store.entries()) {
      if (Number(value.createdAt || 0) < expiresBefore) store.delete(id);
    }
  });
}

function rememberPasskeyChallenge(store, value) {
  clearExpiredPasskeyChallenges();
  const id = `PK-${randomUUID()}`;
  store.set(id, { ...value, createdAt: Date.now() });
  return id;
}

function consumePasskeyChallenge(store, id) {
  clearExpiredPasskeyChallenges();
  const value = store.get(String(id || ''));
  if (!value) return null;
  store.delete(String(id || ''));
  return value;
}

function passkeyProfileKey(profile) {
  return String(profile?.role || '').trim().toUpperCase();
}

function passkeysForProfile(profile) {
  const profileKey = passkeyProfileKey(profile);
  return [...pilotPasskeys.values()].filter(item => item.profileRole === profileKey);
}

function passkeyPublicView(passkey) {
  return {
    id: passkey.id,
    credentialId: passkey.credentialId,
    createdAt: passkey.createdAt,
    lastUsedAt: passkey.lastUsedAt || null,
    transports: Array.isArray(passkey.transports) ? passkey.transports : []
  };
}

function pilotSessionSignature(payload) {
  return createHmac('sha256', PILOT_SESSION_SECRET).update(payload).digest('base64url');
}

function makePilotSession(profile) {
  const payload = Buffer.from(JSON.stringify({
    role: profile.role,
    name: profile.name,
    exp: Math.floor(Date.now() / 1000) + PILOT_SESSION_MAX_AGE_SECONDS
  })).toString('base64url');
  return `${payload}.${pilotSessionSignature(payload)}`;
}

function readPilotSession(req) {
  const token = parseCookies(req)[PILOT_COOKIE_NAME];
  if (!token || !token.includes('.')) return null;
  const [payload, signature] = token.split('.');
  if (!payload || !signature) return null;
  const expected = pilotSessionSignature(payload);
  const receivedBytes = Buffer.from(signature);
  const expectedBytes = Buffer.from(expected);
  if (receivedBytes.length !== expectedBytes.length || !timingSafeEqual(receivedBytes, expectedBytes)) return null;
  try {
    const session = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
    if (!session?.role || !session?.name || Number(session.exp) <= Math.floor(Date.now() / 1000)) return null;
    return { role: String(session.role), name: String(session.name), exp: Number(session.exp) };
  } catch {
    return null;
  }
}

function hasPilotAccess(req) {
  const session = readPilotSession(req);
  return Boolean(session && pilotAccessProfiles().some(profile => (
    profile.active
    && profile.role === session.role
    && profile.name === session.name
  )));
}

function pilotActor(req) {
  const session = req.pilotSession || readPilotSession(req);
  return session ? `${session.role} / ${session.name}` : 'SYSTEM';
}

function requirePilotAccess(req, res, next) {
  const session = readPilotSession(req);
  const activeProfile = session
    ? pilotAccessProfiles().find(profile => profile.active && profile.role === session.role && profile.name === session.name)
    : null;
  if (session && activeProfile) {
    req.pilotSession = session;
    req.pilotProfile = activeProfile;
    return next();
  }
  return res.status(401).json({ error: 'PILOT ACCESS REQUIRED' });
}

function requireFlightCrew(req, res) {
  if (['COMMANDER', 'SECONDARY'].includes(req.pilotSession?.role)) return true;
  res.status(403).json({ error: 'COMMANDER OR SECONDARY PILOT ACCESS REQUIRED' });
  return false;
}

function requireOperationsControl(req, res) {
  if (['COMMANDER', 'DISPATCH'].includes(req.pilotSession?.role)) return true;
  res.status(403).json({ error: 'COMMANDER OR OPERATIONS ACCESS REQUIRED' });
  return false;
}

function pilotCookieOptions(profile) {
  const secure = process.env.NODE_ENV === 'production';
  return [
    `${PILOT_COOKIE_NAME}=${makePilotSession(profile)}`,
    'Path=/',
    'HttpOnly',
    'SameSite=Lax',
    `Max-Age=${PILOT_SESSION_MAX_AGE_SECONDS}`,
    secure ? 'Secure' : ''
  ].filter(Boolean).join('; ');
}

function normalizeBookingText(input, max = 80) {
  return String(input || '')
    .trim()
    .replace(/\s+/g, ' ')
    .slice(0, max);
}

const CREW_LOGBOOK_VERSION = 'NGA-CREW-LOGBOOK-2026-09';
const CREW_LOGBOOK_ROLES = Object.freeze(['PIC', 'SIC', 'DUAL', 'INSTRUCTOR', 'OBSERVER', 'SAFETY PILOT', 'OTHER']);
const CREW_LOGBOOK_STATUSES = Object.freeze(['DRAFT', 'CONFIRMED', 'VOID']);
const CREW_LOGBOOK_AUDIT_LIMIT = 100;
const CREW_LOGBOOK_MAX_DURATION_MINUTES = 72 * 60;

function crewLogbookOwner(req) {
  const role = normalizeBookingText(req.pilotSession?.role, 30).toUpperCase();
  const name = normalizeBookingText(req.pilotSession?.name, 80).toUpperCase();
  return {
    key: `${role}|${name}`,
    role,
    name
  };
}

function requireCrewLogbookAccess(req, res, next) {
  if (!requireFlightCrew(req, res)) return;
  next();
}

function crewLogbookPublicView(entry) {
  const { crewKey, ...view } = entry;
  return view;
}

function crewLogbookEntryForRequest(req, id) {
  const owner = crewLogbookOwner(req);
  return crewLogbookEntries.find(entry => entry.id === String(id || '').trim().toUpperCase() && entry.crewKey === owner.key) || null;
}

function crewLogbookAudit(entry, type, actor, detail = '') {
  const event = {
    id: `LGA-${randomUUID().slice(0, 8).toUpperCase()}`,
    type,
    at: new Date().toISOString(),
    by: actor,
    detail: normalizeBookingText(detail, 400)
  };
  entry.audit = [...(Array.isArray(entry.audit) ? entry.audit : []), event].slice(-CREW_LOGBOOK_AUDIT_LIMIT);
  return event;
}

function crewLogbookTimestamp(value, label, errors) {
  const raw = String(value ?? '').trim();
  if (!raw) return '';
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d{1,3})?)?(?:Z|[+-]\d{2}:?\d{2})$/i.test(raw)) {
    errors.push(`${label} MUST BE AN ISO 8601 TIMESTAMP WITH A UTC OFFSET`);
    return '';
  }
  const instant = new Date(raw);
  if (!Number.isFinite(instant.getTime())) {
    errors.push(`${label} IS NOT A VALID TIMESTAMP`);
    return '';
  }
  return instant.toISOString();
}

function validCrewLogbookDate(value) {
  const date = String(value || '');
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return false;
  const parsed = new Date(`${date}T00:00:00.000Z`);
  return Number.isFinite(parsed.getTime()) && parsed.toISOString().slice(0, 10) === date;
}

function crewLogbookInteger(value, label, errors, max = CREW_LOGBOOK_MAX_DURATION_MINUTES) {
  if (value === null || value === undefined || String(value).trim() === '') return 0;
  const number = Number(value);
  if (!Number.isFinite(number) || number < 0 || number > max) {
    errors.push(`${label} MUST BE BETWEEN 0 AND ${max}`);
    return 0;
  }
  return Math.round(number);
}

function deriveCrewLogbookDurations(entry, errors = []) {
  const ordered = [
    ['OUT', entry.outAt],
    ['OFF', entry.offAt],
    ['ON', entry.onAt],
    ['IN', entry.inAt]
  ].filter(([, value]) => value);
  for (let index = 1; index < ordered.length; index += 1) {
    if (new Date(ordered[index][1]).getTime() < new Date(ordered[index - 1][1]).getTime()) {
      errors.push(`${ordered[index][0]} MUST NOT BE EARLIER THAN ${ordered[index - 1][0]}`);
    }
  }
  const minutesBetween = (start, end, label) => {
    if (!start || !end) return null;
    const minutes = Math.round((new Date(end).getTime() - new Date(start).getTime()) / 60000);
    if (minutes < 0) errors.push(`${label} TIME CANNOT BE NEGATIVE`);
    if (minutes > CREW_LOGBOOK_MAX_DURATION_MINUTES) errors.push(`${label} TIME EXCEEDS 72 HOURS`);
    return minutes >= 0 && minutes <= CREW_LOGBOOK_MAX_DURATION_MINUTES ? minutes : null;
  };
  entry.blockMinutes = minutesBetween(entry.outAt, entry.inAt, 'BLOCK');
  entry.airborneMinutes = minutesBetween(entry.offAt, entry.onAt, 'AIRBORNE');
  if (entry.blockMinutes !== null && entry.airborneMinutes !== null && entry.airborneMinutes > entry.blockMinutes) {
    errors.push('AIRBORNE TIME CANNOT EXCEED BLOCK TIME');
  }
  return entry;
}

function applyCrewLogbookFields(base, input = {}) {
  const next = { ...base };
  const errors = [];
  const changedFields = [];
  const setField = (field, value) => {
    if (JSON.stringify(next[field]) === JSON.stringify(value)) return;
    next[field] = value;
    changedFields.push(field);
  };
  const has = field => Object.prototype.hasOwnProperty.call(input, field);
  if (has('date')) {
    const date = normalizeBookingText(input.date, 10);
    if (date && !validCrewLogbookDate(date)) errors.push('DATE MUST BE A VALID YYYY-MM-DD DATE');
    setField('date', date);
  }
  const textFields = [
    ['flightReference', 40, true],
    ['aircraftRegistration', 20, true],
    ['aircraftType', 40, true],
    ['departure', 12, true],
    ['destination', 12, true]
  ];
  textFields.forEach(([field, max, uppercase]) => {
    if (!has(field)) return;
    const value = normalizeBookingText(input[field], max);
    setField(field, uppercase ? value.toUpperCase() : value);
  });
  if (has('role')) {
    const role = normalizeBookingText(input.role, 30).toUpperCase();
    if (role && !CREW_LOGBOOK_ROLES.includes(role)) errors.push('INVALID LOGBOOK DUTY ROLE');
    setField('role', role);
  }
  const timestampAliases = [
    ['outAt', 'actualOut', 'OUT'],
    ['offAt', 'actualOff', 'OFF'],
    ['onAt', 'actualOn', 'ON'],
    ['inAt', 'actualIn', 'IN']
  ];
  timestampAliases.forEach(([field, alias, label]) => {
    if (!has(field) && !has(alias)) return;
    setField(field, crewLogbookTimestamp(has(field) ? input[field] : input[alias], label, errors));
  });
  const minuteFields = [
    ['picMinutes', 'PIC TIME'],
    ['sicMinutes', 'SIC TIME'],
    ['dualMinutes', 'DUAL TIME'],
    ['instructorMinutes', 'INSTRUCTOR TIME'],
    ['nightMinutes', 'NIGHT TIME'],
    ['instrumentMinutes', 'INSTRUMENT TIME']
  ];
  minuteFields.forEach(([field, label]) => {
    if (has(field)) setField(field, crewLogbookInteger(input[field], label, errors));
  });
  [['landingsDay', 'DAY LANDINGS'], ['landingsNight', 'NIGHT LANDINGS']].forEach(([field, label]) => {
    if (has(field)) setField(field, crewLogbookInteger(input[field], label, errors, 99));
  });
  if (has('remarks')) {
    const remarks = String(input.remarks || '').trim().replace(/\r/g, '').slice(0, 1200);
    setField('remarks', remarks);
  }
  deriveCrewLogbookDurations(next, errors);
  const block = next.blockMinutes;
  if (block !== null) {
    minuteFields.forEach(([field, label]) => {
      if (Number(next[field] || 0) > block) errors.push(`${label} CANNOT EXCEED BLOCK TIME`);
    });
  }
  return { entry: next, errors: [...new Set(errors)], changedFields };
}

function crewLogbookConfirmationErrors(entry) {
  const errors = [];
  if (!validCrewLogbookDate(entry.date)) errors.push('A VALID FLIGHT DATE IS REQUIRED');
  if (!entry.flightReference) errors.push('FLIGHT REFERENCE IS REQUIRED');
  if (!entry.aircraftRegistration) errors.push('AIRCRAFT REGISTRATION IS REQUIRED');
  if (!entry.aircraftType) errors.push('AIRCRAFT TYPE IS REQUIRED');
  if (!entry.departure || !entry.destination) errors.push('DEPARTURE AND DESTINATION ARE REQUIRED');
  if (!CREW_LOGBOOK_ROLES.includes(entry.role)) errors.push('DUTY ROLE IS REQUIRED');
  if (!entry.outAt || !entry.inAt) errors.push('OUT AND IN TIMES ARE REQUIRED');
  if (Boolean(entry.offAt) !== Boolean(entry.onAt)) errors.push('OFF AND ON TIMES MUST BE ENTERED TOGETHER');
  deriveCrewLogbookDurations(entry, errors);
  if (!(Number(entry.blockMinutes) > 0)) errors.push('BLOCK TIME MUST BE GREATER THAN ZERO');
  const requiredCredit = {
    PIC: 'picMinutes',
    SIC: 'sicMinutes',
    DUAL: 'dualMinutes',
    INSTRUCTOR: 'instructorMinutes'
  }[entry.role];
  if (requiredCredit && !(Number(entry[requiredCredit]) > 0)) {
    errors.push(`${entry.role} CREDIT MUST BE GREATER THAN ZERO`);
  }
  return [...new Set(errors)];
}

function crewLogbookCompactUtcClock(value) {
  const match = String(value || '').toUpperCase().match(/(?:^|\s)(\d{2})(\d{2})Z(?:\/|\s|$)/);
  if (!match) return null;
  const hour = Number(match[1]);
  const minute = Number(match[2]);
  if (hour > 23 || minute > 59) return null;
  return { hour, minute };
}

function crewLogbookLegacyMovementIso(value, expectedIso, previousIso = '') {
  const clock = crewLogbookCompactUtcClock(value);
  if (!clock) return '';
  const expected = new Date(expectedIso || '');
  const anchor = Number.isFinite(expected.getTime()) ? expected : new Date();
  const candidates = [-2, -1, 0, 1, 2].map(dayOffset => new Date(Date.UTC(
    anchor.getUTCFullYear(),
    anchor.getUTCMonth(),
    anchor.getUTCDate() + dayOffset,
    clock.hour,
    clock.minute
  )));
  const previousTime = previousIso ? new Date(previousIso).getTime() : Number.NEGATIVE_INFINITY;
  const orderedCandidates = candidates.filter(candidate => candidate.getTime() >= previousTime);
  const available = orderedCandidates.length ? orderedCandidates : candidates;
  available.sort((left, right) => Math.abs(left.getTime() - anchor.getTime()) - Math.abs(right.getTime() - anchor.getTime()));
  return available[0]?.toISOString() || '';
}

function crewLogbookFlightRequest(reference) {
  const normalized = String(reference || '').trim().toUpperCase();
  return bookingRequests.find(request => (
    String(request.id || '').toUpperCase() === normalized
    || String(request.flightId || '').toUpperCase() === normalized
  )) || null;
}

function crewLogbookPrefill(request, req) {
  const owner = crewLogbookOwner(req);
  const plan = request.operationalFlightPlan
    ? normalizeOperationalFlightPlan(request.operationalFlightPlan, request)
    : operationalFlightPlanDefaults(request);
  const smartSchedule = ofpSmartSchedule(
    plan.dateUtc,
    plan.scheduledOutLocal,
    plan.departureTimeZone || bookingAirportTimeZone(plan.departure),
    plan.estimatedEnrouteMinutes,
    plan.departureTimeOccurrence
  );
  let previousIso = '';
  const actualTimes = {};
  ['out', 'off', 'on', 'in'].forEach(phase => {
    const field = `actual${phase[0].toUpperCase()}${phase.slice(1)}`;
    const isoField = `${field}Iso`;
    const storedIso = crewLogbookTimestamp(plan[isoField], phase.toUpperCase(), []);
    const inferredIso = storedIso || crewLogbookLegacyMovementIso(plan[field], smartSchedule?.[phase]?.instant, previousIso);
    actualTimes[`${phase}At`] = inferredIso;
    if (inferredIso) previousIso = inferredIso;
  });
  const crewName = owner.name;
  const commander = normalizeBookingText(plan.commanderName || request.crew?.commander, 80).toUpperCase();
  const secondary = normalizeBookingText(request.crew?.secondary, 80).toUpperCase();
  const role = crewName && crewName === commander
    ? 'PIC'
    : crewName && crewName === secondary
      ? 'SIC'
      : owner.role === 'COMMANDER' ? 'PIC' : 'SIC';
  const movementCount = Object.values(actualTimes).filter(Boolean).length;
  const warnings = [];
  if (!movementCount) warnings.push('NO ACTUAL MOVEMENT TIMES RECORDED; ENTER OUT/OFF/ON/IN BEFORE CONFIRMING');
  else if (!actualTimes.outAt || !actualTimes.inAt) warnings.push('ACTUAL MOVEMENT RECORD IS INCOMPLETE');
  if (!plan.releaseAccepted) warnings.push('OFP IS NOT PIC RELEASED; PREFILL REMAINS A DRAFT');
  const prefill = {
    date: normalizeBookingText(plan.dateUtc || request.requestDate, 10),
    flightId: request.id,
    flightReference: normalizeBookingText(plan.flightReference || request.id, 40).toUpperCase(),
    aircraftRegistration: normalizeBookingText(plan.aircraftRegistration, 20).toUpperCase(),
    aircraftType: normalizeBookingText(plan.aircraftModel || plan.aircraftCode || request.aircraft, 40).toUpperCase(),
    departure: normalizeBookingText(plan.departure || request.dep, 12).toUpperCase(),
    destination: normalizeBookingText(plan.destination || request.arr, 12).toUpperCase(),
    role,
    ...actualTimes,
    source: movementCount ? 'FLIGHT MOVEMENT PREFILL' : 'LINKED FLIGHT DRAFT'
  };
  const derived = applyCrewLogbookFields({
    ...prefill,
    blockMinutes: null,
    airborneMinutes: null,
    picMinutes: 0,
    sicMinutes: 0,
    dualMinutes: 0,
    instructorMinutes: 0,
    nightMinutes: 0,
    instrumentMinutes: 0,
    landingsDay: 0,
    landingsNight: 0,
    remarks: ''
  }, {});
  return {
    ...derived.entry,
    warnings,
    linkedFlight: {
      requestId: request.id,
      releaseId: plan.releaseSnapshot?.releaseId || '',
      released: Boolean(plan.releaseAccepted && plan.releaseSnapshot?.releaseId),
      movementCount
    }
  };
}

function newCrewLogbookEntry(req, prefill = {}) {
  const owner = crewLogbookOwner(req);
  const now = new Date().toISOString();
  const localFlightDate = helsinkiFlightDateTime().date || now.slice(0, 10);
  return {
    version: CREW_LOGBOOK_VERSION,
    id: `LOG-${now.slice(0, 10).replaceAll('-', '')}-${randomUUID().slice(0, 8).toUpperCase()}`,
    crewKey: owner.key,
    owner: { role: owner.role, name: owner.name },
    date: localFlightDate,
    flightId: '',
    flightReference: '',
    aircraftRegistration: '',
    aircraftType: '',
    departure: '',
    destination: '',
    role: owner.role === 'COMMANDER' ? 'PIC' : 'SIC',
    outAt: '',
    offAt: '',
    onAt: '',
    inAt: '',
    blockMinutes: null,
    airborneMinutes: null,
    picMinutes: 0,
    sicMinutes: 0,
    dualMinutes: 0,
    instructorMinutes: 0,
    nightMinutes: 0,
    instrumentMinutes: 0,
    landingsDay: 0,
    landingsNight: 0,
    remarks: '',
    source: 'MANUAL PILOT ENTRY',
    status: 'DRAFT',
    createdAt: now,
    createdBy: pilotActor(req),
    updatedAt: now,
    updatedBy: pilotActor(req),
    confirmedAt: '',
    confirmedBy: '',
    voidedAt: '',
    voidedBy: '',
    voidReason: '',
    restoredAt: '',
    restoredBy: '',
    audit: [],
    ...prefill
  };
}

function crewLogbookTotals(entries) {
  const fields = [
    'blockMinutes',
    'airborneMinutes',
    'picMinutes',
    'sicMinutes',
    'dualMinutes',
    'instructorMinutes',
    'nightMinutes',
    'instrumentMinutes',
    'landingsDay',
    'landingsNight'
  ];
  const totals = Object.fromEntries(fields.map(field => [field, entries.reduce((sum, entry) => sum + Number(entry[field] || 0), 0)]));
  totals.flightCount = entries.length;
  totals.hours = Object.fromEntries(fields
    .filter(field => field.endsWith('Minutes'))
    .map(field => [field.replace('Minutes', 'Hours'), Math.round((totals[field] / 60) * 10) / 10]));
  return totals;
}

function crewLogbookStats(entries, now = new Date()) {
  const active = entries.filter(entry => entry.status !== 'VOID');
  const confirmed = active.filter(entry => entry.status === 'CONFIRMED');
  const currentFlightDate = helsinkiFlightDateTime().date || now.toISOString().slice(0, 10);
  const dateAnchor = new Date(`${currentFlightDate}T12:00:00.000Z`);
  const dateBefore = days => new Date(dateAnchor.getTime() - ((days - 1) * 86400000)).toISOString().slice(0, 10);
  const recent30 = confirmed.filter(entry => entry.date >= dateBefore(30) && entry.date <= currentFlightDate);
  const recent90 = confirmed.filter(entry => entry.date >= dateBefore(90) && entry.date <= currentFlightDate);
  const byMonth = new Map();
  confirmed.forEach(entry => {
    const month = /^\d{4}-\d{2}/.test(entry.date) ? entry.date.slice(0, 7) : 'UNKNOWN';
    const bucket = byMonth.get(month) || [];
    bucket.push(entry);
    byMonth.set(month, bucket);
  });
  const aircraft = new Map();
  confirmed.forEach(entry => {
    const registration = entry.aircraftRegistration || 'UNSPECIFIED';
    const bucket = aircraft.get(registration) || [];
    bucket.push(entry);
    aircraft.set(registration, bucket);
  });
  return {
    scope: 'CONFIRMED NON-VOID ENTRIES',
    statusCounts: Object.fromEntries(CREW_LOGBOOK_STATUSES.map(status => [status.toLowerCase(), entries.filter(entry => entry.status === status).length])),
    totals: crewLogbookTotals(confirmed),
    recent: {
      last30Days: crewLogbookTotals(recent30),
      last90Days: crewLogbookTotals(recent90),
      windowStart30: dateBefore(30),
      windowStart90: dateBefore(90)
    },
    byMonth: [...byMonth.entries()].sort(([left], [right]) => right.localeCompare(left)).slice(0, 12).map(([month, monthEntries]) => ({
      month,
      ...crewLogbookTotals(monthEntries)
    })),
    byAircraft: [...aircraft.entries()].map(([registration, aircraftEntries]) => ({
      registration,
      ...crewLogbookTotals(aircraftEntries)
    })).sort((left, right) => right.blockMinutes - left.blockMinutes).slice(0, 10),
    activityAdvisory: 'RECENCY TOTALS ARE AN ACTIVITY SUMMARY ONLY. THE PILOT REMAINS RESPONSIBLE FOR DETERMINING LEGAL LICENCE, RATING AND CURRENCY COMPLIANCE.'
  };
}

function filterCrewLogbookEntries(entries, query = {}) {
  const status = normalizeBookingText(query.status, 20).toUpperCase();
  const role = normalizeBookingText(query.role, 30).toUpperCase();
  const from = normalizeBookingText(query.from, 10);
  const to = normalizeBookingText(query.to, 10);
  const search = normalizeBookingText(query.q, 100).toUpperCase();
  const includeVoided = String(query.includeVoided || '').toLowerCase() === 'true' || status === 'VOID';
  return entries.filter(entry => {
    if (!includeVoided && entry.status === 'VOID') return false;
    if (status && status !== 'ALL' && entry.status !== status) return false;
    if (role && role !== 'ALL' && entry.role !== role) return false;
    if (from && entry.date < from) return false;
    if (to && entry.date > to) return false;
    if (search) {
      const haystack = [
        entry.id,
        entry.flightReference,
        entry.aircraftRegistration,
        entry.aircraftType,
        entry.departure,
        entry.destination,
        entry.remarks
      ].join(' ').toUpperCase();
      if (!haystack.includes(search)) return false;
    }
    return true;
  }).sort((left, right) => (
    String(right.date || '').localeCompare(String(left.date || ''))
    || String(right.createdAt || '').localeCompare(String(left.createdAt || ''))
  ));
}

function normalizeReimbursementStatement(input) {
  if (!input || typeof input !== 'object') return null;
  const charges = Array.isArray(input.charges) ? input.charges.slice(0, 8).map(charge => ({
    description: normalizeBookingText(charge?.description, 80),
    quantity: normalizeBookingText(charge?.quantity, 30),
    unitPrice: normalizeBookingText(charge?.unitPrice, 20),
    amount: normalizeBookingText(charge?.amount, 20)
  })) : [];
  return {
    statementDate: normalizeBookingText(input.statementDate, 30),
    dueDate: normalizeBookingText(input.dueDate, 30),
    deliveryDate: normalizeBookingText(input.deliveryDate, 30),
    crewName: normalizeBookingText(input.crewName, 60),
    crewEmail: normalizeBookingText(input.crewEmail, 120),
    crewPhone: normalizeBookingText(input.crewPhone, 40),
    passengerNumber: normalizeBookingText(input.passengerNumber, 8),
    passengerName: normalizeBookingText(input.passengerName, 60),
    passengerEmail: normalizeBookingText(input.passengerEmail, 120),
    passengerPhone: normalizeBookingText(input.passengerPhone, 40),
    payerName: normalizeBookingText(input.payerName, 80),
    payerEmail: normalizeBookingText(input.payerEmail, 120),
    payerPhone: normalizeBookingText(input.payerPhone, 40),
    bankName: normalizeBookingText(input.bankName, 60),
    accountName: normalizeBookingText(input.accountName, 80),
    iban: normalizeBookingText(input.iban, 60),
    bic: normalizeBookingText(input.bic, 30),
    siirtoPhone: normalizeBookingText(input.siirtoPhone, 40),
    paymentReference: normalizeBookingText(input.paymentReference, 80),
    charges
  };
}

function operationalPlanNumber(input, fallback = 0, min = -100000, max = 100000) {
  const value = Number(String(input ?? '').replace(',', '.'));
  if (!Number.isFinite(value)) return fallback;
  return Math.max(min, Math.min(max, Math.round(value * 100) / 100));
}

function optionalOperationalNumber(input, fallback = null, min = -100000, max = 100000) {
  if (input === null || input === undefined || String(input).trim() === '') return fallback;
  return operationalPlanNumber(input, fallback, min, max);
}

function normalizeAircraftOperationalStatus(input, fallback = aircraftOperationalStatus) {
  const source = input && typeof input === 'object' ? input : {};
  const previous = fallback && typeof fallback === 'object' ? fallback : {};
  const serviceability = String(source.serviceability ?? previous.serviceability ?? 'RESTRICTED').trim().toUpperCase();
  const allowedServiceability = new Set(['SERVICEABLE', 'RESTRICTED', 'GROUNDED']);
  const logSource = Array.isArray(source.fuelLog) ? source.fuelLog : Array.isArray(previous.fuelLog) ? previous.fuelLog : [];
  const fuelLog = logSource.slice(-AIRCRAFT_STATUS_LOG_LIMIT).map(item => ({
    id: normalizeBookingText(item?.id, 50) || randomUUID(),
    flightId: normalizeBookingText(item?.flightId, 50).toUpperCase(),
    phase: normalizeBookingText(item?.phase, 30).toUpperCase(),
    fuelGal: optionalOperationalNumber(item?.fuelGal, null, 0, AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.fuel.usableGallons),
    oilQuarts: optionalOperationalNumber(item?.oilQuarts, null, 0, 20),
    note: normalizeBookingText(item?.note, 240),
    recordedAt: normalizeBookingText(item?.recordedAt, 50),
    recordedBy: normalizeBookingText(item?.recordedBy, 100)
  }));
  return {
    version: 'NGA-AIRCRAFT-STATUS-2026-07',
    aircraftKey: AIRCRAFT_STATUS_KEY,
    serviceability: allowedServiceability.has(serviceability) ? serviceability : 'RESTRICTED',
    fuelOnBoardGal: optionalOperationalNumber(source.fuelOnBoardGal, previous.fuelOnBoardGal ?? null, 0, AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.fuel.usableGallons),
    oilQuarts: optionalOperationalNumber(source.oilQuarts, previous.oilQuarts ?? null, 0, 20),
    tachHours: optionalOperationalNumber(source.tachHours, previous.tachHours ?? null, 0, 100000),
    airframeHours: optionalOperationalNumber(source.airframeHours, previous.airframeHours ?? null, 0, 100000),
    nextMaintenanceDate: normalizeBookingText(source.nextMaintenanceDate ?? previous.nextMaintenanceDate, 20),
    nextMaintenanceTachHours: optionalOperationalNumber(source.nextMaintenanceTachHours, previous.nextMaintenanceTachHours ?? null, 0, 100000),
    maintenanceNote: normalizeBookingText(source.maintenanceNote ?? previous.maintenanceNote, 300),
    statusNote: normalizeBookingText(source.statusNote ?? previous.statusNote, 300),
    updatedAt: normalizeBookingText(source.updatedAt ?? previous.updatedAt, 50),
    updatedBy: normalizeBookingText(source.updatedBy ?? previous.updatedBy, 100),
    fuelLog
  };
}

const OPERATIONAL_RELEASE_CHECK_KEYS = Object.freeze(['weather', 'performance', 'weightBalance', 'fuel']);

function normalizeOperationalReleaseChecks(input) {
  const source = input && typeof input === 'object' ? input : {};
  return Object.fromEntries(OPERATIONAL_RELEASE_CHECK_KEYS.map(key => {
    const item = source[key] && typeof source[key] === 'object' ? source[key] : {};
    return [key, {
      completed: item.completed === true || item.completed === 'true',
      completedAt: normalizeBookingText(item.completedAt, 50),
      completedBy: normalizeBookingText(item.completedBy, 100)
    }];
  }));
}

function normalizeOperationalPerformanceSnapshot(input) {
  if (!input || typeof input !== 'object') return null;
  const numberOrNull = (value, min = -100000, max = 100000) => {
    if (value === null || value === undefined || String(value).trim() === '') return null;
    const number = Number(value);
    if (!Number.isFinite(number)) return null;
    return Math.max(min, Math.min(max, Math.round(number * 100) / 100));
  };
  const normalizeLeg = leg => ({
    airport: normalizeBookingText(leg?.airport, 8).toUpperCase(),
    runway: normalizeBookingText(leg?.runway, 12).toUpperCase(),
    headingDeg: numberOrNull(leg?.headingDeg, 0, 360),
    runwayLengthFt: numberOrNull(leg?.runwayLengthFt, 0, 30000),
    surface: normalizeBookingText(leg?.surface, 40).toUpperCase(),
    widthFt: numberOrNull(leg?.widthFt, 0, 1000),
    windRaw: normalizeBookingText(leg?.windRaw, 120).toUpperCase(),
    headwindKt: numberOrNull(leg?.headwindKt, -200, 200),
    crosswindKt: numberOrNull(leg?.crosswindKt, -200, 200),
    oatC: numberOrNull(leg?.oatC, -100, 100),
    qnhHpa: numberOrNull(leg?.qnhHpa, 800, 1200),
    densityAltitudeFt: numberOrNull(leg?.densityAltitudeFt, -5000, 30000),
    elevationFt: numberOrNull(leg?.elevationFt, -2000, 30000),
    plannedWeightLb: numberOrNull(leg?.plannedWeightLb, 0, 10000),
    groundRollFt: numberOrNull(leg?.groundRollFt, 0, 30000),
    requiredDistanceFt: numberOrNull(leg?.requiredDistanceFt, 0, 30000),
    runwayMarginFt: numberOrNull(leg?.runwayMarginFt, -30000, 30000),
    accelerateStopFt: numberOrNull(leg?.accelerateStopFt, 0, 30000),
    accelerateStopMarginFt: numberOrNull(leg?.accelerateStopMarginFt, -30000, 30000),
    status: normalizeBookingText(leg?.status, 30).toUpperCase(),
    weatherMode: normalizeBookingText(leg?.weatherMode, 30).toUpperCase(),
    weatherStation: normalizeBookingText(leg?.weatherStation, 8).toUpperCase(),
    weatherAgeMinutes: numberOrNull(leg?.weatherAgeMinutes, 0, 10000),
    manualOverride: leg?.manualOverride === true || leg?.manualOverride === 'true'
  });
  return {
    capturedAt: normalizeBookingText(input.capturedAt, 40),
    source: normalizeBookingText(input.source, 80).toUpperCase() || 'NGA WEATHER / AIRPORT DATABASE',
    profileVersion: normalizeBookingText(input.profileVersion, 40).toUpperCase() || 'NGA-PA28R-1',
    overallStatus: normalizeBookingText(input.overallStatus, 30).toUpperCase(),
    departure: normalizeLeg(input.departure),
    arrival: normalizeLeg(input.arrival)
  };
}

const OPERATIONAL_ROUTE_LEG_TYPES = Object.freeze(['AIRPORT', 'IFR WAYPOINT', 'VFR POINT', 'NAVAID', 'AIRWAY', 'DCT', 'HOLD']);

function normalizeOperationalRouteLegs(input) {
  if (!Array.isArray(input)) return [];
  return input.slice(0, 80).map(item => {
    const type = normalizeBookingText(item?.type, 24).toUpperCase();
    const ident = normalizeBookingText(item?.ident, 32).toUpperCase().replace(/[^A-Z0-9./+\-]/g, '');
    if (!ident) return null;
    return {
      type: OPERATIONAL_ROUTE_LEG_TYPES.includes(type) ? type : 'IFR WAYPOINT',
      ident,
      name: normalizeBookingText(item?.name, 80),
      source: normalizeBookingText(item?.source, 80).toUpperCase() || 'PILOT ENTRY'
    };
  }).filter(Boolean);
}

function normalizeOperationalFlightPlan(input, request) {
  if (!input || typeof input !== 'object') return null;
  const defaults = operationalFlightPlanDefaults(request);
  const textField = (name, max = 80) => normalizeBookingText(input[name] ?? defaults[name], max);
  const numberField = (name, min = 0, max = 10000) => operationalPlanNumber(input[name], defaults[name], min, max);
  const optionalNumberField = (name, min = 0, max = 10000) => {
    const raw = input[name];
    if (raw === null || raw === undefined || String(raw).trim() === '') return null;
    return operationalPlanNumber(raw, null, min, max);
  };
  const legacyManualLoad = input.loadMode === null || input.loadMode === undefined
    ? [input.passengerWeightOverrideLb, input.baggageWeightOverrideLb]
      .some(value => value !== null && value !== undefined && String(value).trim() !== '' && Number.isFinite(Number(value)))
    : false;
  const legacyScheduledLocalMatch = String(input.scheduledOut || '').toUpperCase().match(/(\d{2})(\d{2})L/);
  const legacyScheduledLocal = legacyScheduledLocalMatch
    ? `${legacyScheduledLocalMatch[1]}:${legacyScheduledLocalMatch[2]}`
    : '';
  const scheduledLocalSource = Object.prototype.hasOwnProperty.call(input, 'scheduledOutLocal')
    ? input.scheduledOutLocal
    : (legacyScheduledLocal || defaults.scheduledOutLocal);
  const scheduledUtcSource = Object.prototype.hasOwnProperty.call(input, 'scheduledOutUtc')
    ? input.scheduledOutUtc
    : defaults.scheduledOutUtc;
  const plan = {
    version: 'NGA-OFP-2026-08-SMART-SCHEDULE',
    importReviewed: input.importReviewed === true,
    updatedAt: new Date().toISOString(),
    dateUtc: textField('dateUtc', 20),
    operatorIcao: textField('operatorIcao', 3).toUpperCase() || defaults.operatorIcao,
    // The OFP reference belongs to the internal flight file and is never supplied
    // by the browser, even though older drafts may still contain this property.
    flightReference: normalizeBookingText(request?.id || defaults.flightReference, 40).toUpperCase(),
    // Retained as an empty compatibility property for older saved OFP records.
    // Private operations are identified by flightReference, not a flight number.
    flightNumber: '',
    aircraftRegistration: textField('aircraftRegistration', 16).toUpperCase() || defaults.aircraftRegistration,
    aircraftModel: textField('aircraftModel', 40).toUpperCase() || defaults.aircraftModel,
    aircraftCode: textField('aircraftCode', 24).toUpperCase() || defaults.aircraftCode,
    loadMode: String(input.loadMode ?? (legacyManualLoad ? 'MANUAL' : defaults.loadMode)).toUpperCase() === 'MANUAL' ? 'MANUAL' : 'BOOKING',
    commanderName: textField('commanderName', 60).toUpperCase(),
    commanderPhone: textField('commanderPhone', 40),
    callsign: textField('callsign', 40).toUpperCase(),
    // The booking route is the initial OFP source, but the operational route can be
    // adjusted by the pilot without altering the passenger-facing reservation.
    departure: textField('departure', 8).toUpperCase(),
    destination: textField('destination', 8).toUpperCase(),
    depRunway: textField('depRunway', 12).toUpperCase(),
    arrRunway: textField('arrRunway', 12).toUpperCase(),
    routeMode: ['IFR', 'VFR'].includes(textField('routeMode', 8).toUpperCase())
      ? textField('routeMode', 8).toUpperCase()
      : (textField('flightRules', 16).toUpperCase() === 'IFR' ? 'IFR' : 'VFR'),
    departureProcedure: textField('departureProcedure', 40).toUpperCase(),
    arrivalProcedure: textField('arrivalProcedure', 40).toUpperCase(),
    approachProcedure: textField('approachProcedure', 40).toUpperCase(),
    routeDataSource: textField('routeDataSource', 80).toUpperCase() || 'PILOT / CURRENT AIP',
    routeLegs: normalizeOperationalRouteLegs(input.routeLegs ?? defaults.routeLegs),
    route: textField('route', 240).toUpperCase(),
    clearance: textField('clearance', 240).toUpperCase(),
    alternate: textField('alternate', 16).toUpperCase(),
    alternateRoute: textField('alternateRoute', 180).toUpperCase(),
    flightRules: textField('flightRules', 16).toUpperCase() || 'VFR',
    cruiseFlightLevel: textField('cruiseFlightLevel', 12).toUpperCase(),
    cruiseSpeedKt: numberField('cruiseSpeedKt', 0, 300),
    distanceNm: numberField('distanceNm', 0, 3000),
    estimatedEnrouteMinutes: numberField('estimatedEnrouteMinutes', 0, 1440),
    departureTimeZone: textField('departureTimeZone', 80) || defaults.departureTimeZone,
    departureTimeOccurrence: ['EARLIER', 'LATER'].includes(textField('departureTimeOccurrence', 12).toUpperCase())
      ? textField('departureTimeOccurrence', 12).toUpperCase()
      : '',
    scheduledOutLocal: normalizeBookingText(scheduledLocalSource, 8),
    scheduledOutUtc: normalizeBookingText(scheduledUtcSource, 8).toUpperCase(),
    estimatedOut: textField('estimatedOut', 24).toUpperCase(),
    estimatedOff: textField('estimatedOff', 24).toUpperCase(),
    estimatedOn: textField('estimatedOn', 24).toUpperCase(),
    estimatedIn: textField('estimatedIn', 24).toUpperCase(),
    scheduledOut: textField('scheduledOut', 24).toUpperCase(),
    scheduledOff: textField('scheduledOff', 24).toUpperCase(),
    scheduledOn: textField('scheduledOn', 24).toUpperCase(),
    scheduledIn: textField('scheduledIn', 24).toUpperCase(),
    actualOut: textField('actualOut', 24).toUpperCase(),
    actualOff: textField('actualOff', 24).toUpperCase(),
    actualOn: textField('actualOn', 24).toUpperCase(),
    actualIn: textField('actualIn', 24).toUpperCase(),
    actualOutIso: textField('actualOutIso', 40),
    actualOffIso: textField('actualOffIso', 40),
    actualOnIso: textField('actualOnIso', 40),
    actualInIso: textField('actualInIso', 40),
    fuelFlowGph: numberField('fuelFlowGph', 0, 40),
    taxiFuelGal: numberField('taxiFuelGal', 0, 100),
    tripFuelGal: numberField('tripFuelGal', 0, 100),
    contingencyFuelGal: numberField('contingencyFuelGal', 0, 100),
    alternateFuelGal: numberField('alternateFuelGal', 0, 100),
    finalReserveFuelGal: numberField('finalReserveFuelGal', 0, 100),
    extraFuelGal: numberField('extraFuelGal', 0, 100),
    alternateDistanceNm: numberField('alternateDistanceNm', 0, 1000),
    alternateEetMinutes: numberField('alternateEetMinutes', 0, 1440),
    bemLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.basicEmptyWeightLbs,
    bemArmIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.basicEmptyCgIn,
    crew1Lb: numberField('crew1Lb', 0, 600),
    crew2Lb: numberField('crew2Lb', 0, 600),
    passengerWeightOverrideLb: optionalNumberField('passengerWeightOverrideLb', 0, 1200),
    baggageWeightOverrideLb: optionalNumberField('baggageWeightOverrideLb', 0, 600),
    crewArmIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.cockpit.armIn,
    passengerArmIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.rearSeats.armIn,
    fuelArmIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.fuel.armIn,
    baggageArmIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.baggage.armIn,
    baggageLimitLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.baggage.weightLimitLbs,
    fuelCapacityLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.fuel.weightLimitLbs,
    fuelCapacityGal: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.fuel.usableGallons,
    gearRetractionMomentChangeInLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.gearRetractionMomentChangeInLb,
    maxZeroFuelWeightLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxZeroFuelWeightLbs,
    maxRampWeightLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxRampWeightLbs,
    maxTakeoffWeightLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxTakeoffWeightLbs,
    maxLandingWeightLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxLandingWeightLbs,
    cgForwardLimitIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.forwardCgLimits.at(-1).cgIn,
    cgAftLimitIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.aftCgLimits.at(-1).cgIn,
    weightBalanceProfile: AIRCRAFT_WEIGHT_BALANCE_PROFILE,
    performanceSnapshot: normalizeOperationalPerformanceSnapshot(input.performanceSnapshot),
    notamReviewAccepted: input.notamReviewAccepted === true || input.notamReviewAccepted === 'true',
    airspaceReviewAccepted: input.airspaceReviewAccepted === true || input.airspaceReviewAccepted === 'true',
    briefingRemarks: textField('briefingRemarks', 500),
    briefingReviewedAt: textField('briefingReviewedAt', 40),
    releaseChecks: normalizeOperationalReleaseChecks(input.releaseChecks ?? defaults.releaseChecks),
    stabTrim: textField('stabTrim', 20).toUpperCase(),
    releaseName: textField('releaseName', 60).toUpperCase(),
    releaseAccepted: input.releaseAccepted === true || input.releaseAccepted === 'true',
    releaseSnapshot: input.releaseSnapshot && typeof input.releaseSnapshot === 'object' ? input.releaseSnapshot : null
  };
  const catalogDeparture = bookingAirports.find(airport => airport.icao === plan.departure);
  plan.departureTimeZone = catalogDeparture
    ? bookingAirportTimeZone(catalogDeparture)
    : (plan.departureTimeZone || 'UTC');
  const localTimeCandidates = ofpLocalFlightCandidates(
    plan.dateUtc,
    plan.scheduledOutLocal,
    plan.departureTimeZone
  );
  if (localTimeCandidates?.timeZone) plan.departureTimeZone = localTimeCandidates.timeZone;
  plan.departureTimeAmbiguous = Boolean(localTimeCandidates?.candidates.length > 1);
  if (!plan.departureTimeAmbiguous) plan.departureTimeOccurrence = '';
  const smartSchedule = ofpSmartSchedule(
    plan.dateUtc,
    plan.scheduledOutLocal,
    plan.departureTimeZone,
    plan.estimatedEnrouteMinutes,
    plan.departureTimeOccurrence
  );
  if (smartSchedule) {
    plan.departureTimeZone = smartSchedule.timeZone;
    plan.scheduledOutUtc = smartSchedule.out.utc;
    plan.scheduledOutIso = smartSchedule.out.instant;
    plan.scheduledOut = smartSchedule.out.value;
    plan.scheduledOff = smartSchedule.off.value;
    plan.scheduledOn = smartSchedule.on.value;
    plan.scheduledIn = smartSchedule.in.value;
    plan.estimatedOut = smartSchedule.out.value;
    plan.estimatedOff = smartSchedule.off.value;
    plan.estimatedOn = smartSchedule.on.value;
    plan.estimatedIn = smartSchedule.in.value;
  } else {
    plan.scheduledOutUtc = '';
    plan.scheduledOutIso = '';
    plan.scheduledOut = '';
    plan.scheduledOff = '';
    plan.scheduledOn = '';
    plan.scheduledIn = '';
    plan.estimatedOut = '';
    plan.estimatedOff = '';
    plan.estimatedOn = '';
    plan.estimatedIn = '';
  }
  if(plan.aircraftRegistration!=='OH-PMK'){
    const unavailable={...plan,aircraftProfileVerified:false,weightBalanceProfile:null,performanceSnapshot:null,calculationStatus:'NO VERIFIED AIRCRAFT PROFILE',warnings:['NO VERIFIED AIRCRAFT PROFILE FOR THIS REGISTRATION']};
    for(const key of ['bemLb','bemArmIn','crewArmIn','passengerArmIn','fuelArmIn','baggageArmIn','baggageLimitLb','fuelCapacityLb','fuelCapacityGal','gearRetractionMomentChangeInLb','cgForwardLimitIn','cgAftLimitIn','maxZeroFuelWeightLb','maxRampWeightLb','maxTakeoffWeightLb','maxLandingWeightLb','zeroFuelWeightLb','rampWeightLb','takeoffWeightLb','landingWeightLb','zeroFuelCgIn','takeoffCgIn','takeoffGearUpCgIn','landingCgIn','forwardCgLimitIn','aftCgLimitIn'])unavailable[key]=null;
    return unavailable;
  }
  const calculations = operationalFlightPlanCalculations(plan, request);
  return { ...plan, ...calculations,aircraftProfileVerified:true };
}

function operationalPlanDependencyFingerprint(plan, includePerformance = true) {
  if (!plan) return '';
  const values = {
    dateUtc: plan.dateUtc,
    operatorIcao: plan.operatorIcao,
    flightReference: plan.flightReference,
    flightNumber: plan.flightNumber,
    aircraftRegistration: plan.aircraftRegistration,
    aircraftModel: plan.aircraftModel,
    aircraftCode: plan.aircraftCode,
    commanderName: plan.commanderName,
    departure: plan.departure,
    destination: plan.destination,
    depRunway: plan.depRunway,
    arrRunway: plan.arrRunway,
    routeMode: plan.routeMode,
    departureProcedure: plan.departureProcedure,
    arrivalProcedure: plan.arrivalProcedure,
    approachProcedure: plan.approachProcedure,
    route: plan.route,
    routeLegs: plan.routeLegs,
    alternate: plan.alternate,
    alternateRoute: plan.alternateRoute,
    flightRules: plan.flightRules,
    cruiseFlightLevel: plan.cruiseFlightLevel,
    cruiseSpeedKt: plan.cruiseSpeedKt,
    distanceNm: plan.distanceNm,
    estimatedEnrouteMinutes: plan.estimatedEnrouteMinutes,
    departureTimeZone: plan.departureTimeZone,
    departureTimeOccurrence: plan.departureTimeOccurrence,
    scheduledOutLocal: plan.scheduledOutLocal,
    scheduledOutUtc: plan.scheduledOutUtc,
    scheduledOut: plan.scheduledOut,
    scheduledOff: plan.scheduledOff,
    scheduledOn: plan.scheduledOn,
    scheduledIn: plan.scheduledIn,
    fuelFlowGph: plan.fuelFlowGph,
    taxiFuelGal: plan.taxiFuelGal,
    tripFuelGal: plan.tripFuelGal,
    contingencyFuelGal: plan.contingencyFuelGal,
    alternateFuelGal: plan.alternateFuelGal,
    finalReserveFuelGal: plan.finalReserveFuelGal,
    extraFuelGal: plan.extraFuelGal,
    loadMode: plan.loadMode,
    crew1Lb: plan.crew1Lb,
    crew2Lb: plan.crew2Lb,
    passengerWeightOverrideLb: plan.passengerWeightOverrideLb,
    baggageWeightOverrideLb: plan.baggageWeightOverrideLb,
    stabTrim: plan.stabTrim,
    notamReviewAccepted: plan.notamReviewAccepted,
    airspaceReviewAccepted: plan.airspaceReviewAccepted,
    briefingRemarks: plan.briefingRemarks
  };
  if (includePerformance) values.performanceSnapshot = plan.performanceSnapshot;
  return JSON.stringify(values);
}

function operationalPerformanceDependencyFingerprint(plan) {
  if (!plan) return '';
  return JSON.stringify({
    aircraftRegistration: plan.aircraftRegistration,
    aircraftModel: plan.aircraftModel,
    departure: plan.departure,
    destination: plan.destination,
    depRunway: plan.depRunway,
    arrRunway: plan.arrRunway,
    loadMode: plan.loadMode,
    crew1Lb: plan.crew1Lb,
    crew2Lb: plan.crew2Lb,
    passengerWeightOverrideLb: plan.passengerWeightOverrideLb,
    baggageWeightOverrideLb: plan.baggageWeightOverrideLb,
    bookingPassengerWeightLb: plan.bookingPassengerWeightLb,
    bookingBaggageWeightLb: plan.bookingBaggageWeightLb,
    taxiFuelGal: plan.taxiFuelGal,
    tripFuelGal: plan.tripFuelGal,
    contingencyFuelGal: plan.contingencyFuelGal,
    alternateFuelGal: plan.alternateFuelGal,
    finalReserveFuelGal: plan.finalReserveFuelGal,
    extraFuelGal: plan.extraFuelGal
  });
}

function operationalPerformanceSnapshotMatchesPlan(plan) {
  const snapshot = plan?.performanceSnapshot;
  if (!snapshot?.departure || !snapshot?.arrival) return false;
  const same = (left, right) => String(left || '').trim().toUpperCase() === String(right || '').trim().toUpperCase();
  const planWeightsReady = Number(plan.takeoffWeightLb) > Number(AIRCRAFT_PROFILE.basicEmptyWeightLbs)
    && Number(plan.landingWeightLb) > Number(AIRCRAFT_PROFILE.basicEmptyWeightLbs);
  const weightsMatch = !planWeightsReady || (
    Number(snapshot.departure.plannedWeightLb) === Number(plan.takeoffWeightLb)
    && Number(snapshot.arrival.plannedWeightLb) === Number(plan.landingWeightLb)
  );
  return same(snapshot.departure.airport, plan.departure)
    && same(snapshot.departure.runway, plan.depRunway)
    && same(snapshot.arrival.airport, plan.destination)
    && same(snapshot.arrival.runway, plan.arrRunway)
    && weightsMatch;
}

function normalizeBookingEmail(input) {
  return String(input || '')
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9@._+\-]/g, '')
    .slice(0, 120);
}

function normalizeBookingSeats(input) {
  const seats = Number(input);
  if (!Number.isFinite(seats)) return 1;
  return Math.max(1, Math.min(3, Math.round(seats)));
}

function readWalletCredential(base64Name, pathName) {
  if (process.env[base64Name]) return Buffer.from(process.env[base64Name], 'base64');
  if (process.env[pathName]) return fs.readFileSync(process.env[pathName]);
  return null;
}

function getWalletCertificates() {
  const signerCert = readWalletCredential('WALLET_SIGNER_CERT_BASE64', 'WALLET_SIGNER_CERT_PATH');
  const signerKey = readWalletCredential('WALLET_SIGNER_KEY_BASE64', 'WALLET_SIGNER_KEY_PATH');
  const wwdr = readWalletCredential('WALLET_WWDR_BASE64', 'WALLET_WWDR_PATH');
  const passTypeIdentifier = String(process.env.WALLET_PASS_TYPE_IDENTIFIER || '').trim();
  const teamIdentifier = String(process.env.WALLET_TEAM_IDENTIFIER || '').trim();
  if (!signerCert || !signerKey || !wwdr || !passTypeIdentifier || !teamIdentifier) return null;
  return {
    signerCert,
    signerKey,
    wwdr,
    signerKeyPassphrase: process.env.WALLET_SIGNER_KEY_PASSPHRASE || undefined,
    passTypeIdentifier,
    teamIdentifier,
    organizationName: String(process.env.WALLET_ORGANIZATION_NAME || 'NatGlobe Aviation').trim()
  };
}

function walletAsset(name) {
  return fs.readFileSync(path.join(WALLET_ASSETS_DIR, name));
}

function createBoardingPassToken() {
  return randomUUID().replace(/-/g, '');
}

function createAgreementToken() {
  return randomUUID().replace(/-/g, '');
}

function createReimbursementStatementToken() {
  return randomUUID().replace(/-/g, '');
}

function createTimeProposalToken() {
  return randomUUID().replace(/-/g, '');
}

function createBookingManagementToken() {
  return randomUUID().replace(/-/g, '');
}

function getRequestPassengers(request) {
  if (request?.manualFlight) return [];
  return request.passengers?.length ? request.passengers : [{ number: 1, name: request.name }];
}

function ensureAgreementTokens(request) {
  let changed = false;
  getRequestPassengers(request).forEach(passenger => {
    if (!passenger.agreementToken) {
      passenger.agreementToken = createAgreementToken();
      changed = true;
    }
  });
  return changed;
}

function ensureReimbursementStatementToken(request) {
  if (request.reimbursementStatementToken) return false;
  request.reimbursementStatementToken = createReimbursementStatementToken();
  return true;
}

function isBoardingPassReady(request) {
  return request.pilotDecision === 'APPROVED' && request.status === 'CONFIRMED';
}

function estimateBoardingPassFlightTime(depIcao, arrIcao) {
  const minutes = estimateBoardingPassFlightMinutes(depIcao, arrIcao);
  if (minutes === null) return 'TBD';
  return `${String(Math.floor(minutes / 60)).padStart(2, '0')}.${String(minutes % 60).padStart(2, '0')}`;
}

function estimateBoardingPassFlightMinutes(depIcao, arrIcao) {
  const depAirport = bookingAirports.find(airport => airport.icao === depIcao);
  const arrAirport = bookingAirports.find(airport => airport.icao === arrIcao);
  if (!depAirport || !arrAirport) return null;
  if (depAirport.icao === 'EFHN' && arrAirport.icao === 'EFHN') return HANKO_SCENIC_DURATION_MIN;
  if (depAirport.icao === 'EFHV' && arrAirport.icao === HELSINKI_CITY_SIGHTSEEING_CODE) return HELSINKI_CITY_SCENIC_DURATION_MIN;
  if (['EFHV', 'EFNU'].includes(depAirport.icao) && depAirport.icao === arrAirport.icao) return HELSINKI_CITY_SCENIC_DURATION_MIN;
  return Math.max(10, Math.round((kmToNm(haversineKm(depAirport, arrAirport)) / AIRCRAFT_PROFILE.cruiseTasKt) * 60));
}

function boardingPassAirportLabel(icao, fallback) {
  const airport = bookingAirports.find(item => item.icao === icao);
  const displayNames = { Hyvinkaa: 'Hyvinkää', Pyhtaa: 'Pyhtää' };
  const place = displayNames[airport?.city] || airport?.city || airport?.name || fallback || icao || 'TBD';
  return `${place} (${airport?.short || icao || '---'})`;
}

function maskedPassport(passenger) {
  const countryCodes = { Finland: 'FIN', Estonia: 'EST', Sweden: 'SWE', Norway: 'NOR', Denmark: 'DNK', Germany: 'DEU', France: 'FRA', Spain: 'ESP', Italy: 'ITA', Netherlands: 'NLD', Poland: 'POL', 'United Kingdom': 'GBR', Ireland: 'IRL', 'United States': 'USA', Canada: 'CAN' };
  const raw = String(passenger.nationalId || '').replace(/\s/g, '');
  const visiblePart = raw.length > 4 ? raw.slice(0, -4) : '';
  const country = countryCodes[passenger.passportCountry] || String(passenger.passportCountry || 'PPT').slice(0, 3).toUpperCase();
  return visiblePart ? `${country}/${visiblePart}****` : `${country}/VERIFIED`;
}

function boardingPassGate(icao) {
  return BOOKING_TERMINALS[icao] || 'GA STAND';
}

function boardingPassStatus(request) {
  const departure = new Date(`${request.requestDate || ''}T${request.requestTime || '00:00'}:00`);
  if (!Number.isNaN(departure.getTime()) && Date.now() > departure.getTime() + (4 * 60 * 60 * 1000)) {
    return { label: 'COMPLETED', tone: 'completed' };
  }
  if (request.status === 'DECLINED') return { label: 'DECLINED', tone: 'declined' };
  if (request.status === 'NEEDS INFO') return { label: 'PENDING', tone: 'pending' };
  return { label: 'CONFIRMED', tone: 'confirmed' };
}

function formatBoardingPassDate(value) {
  const match = String(value || '').match(/^(\d{4})-(\d{2})-(\d{2})$/);
  return match ? `${match[3]}.${match[2]}.${match[1]}` : (value || 'TBD');
}

function formatBoardingPassTime(value) {
  const match = String(value || '').match(/^(\d{1,2}):(\d{2})$/);
  return match ? `${String(match[1]).padStart(2, '0')}.${match[2]}` : (value || 'TBD');
}

function boardingPassBoardingTime(departureTime) {
  const match = String(departureTime || '').match(/^(\d{1,2}):(\d{2})$/);
  if (!match) return 'TBD';
  const minutes = ((Number(match[1]) * 60) + Number(match[2]) - 20 + (24 * 60)) % (24 * 60);
  return `${String(Math.floor(minutes / 60)).padStart(2, '0')}.${String(minutes % 60).padStart(2, '0')}`;
}

function boardingPassArrivalTime(departureTime, depIcao, arrIcao) {
  const match = String(departureTime || '').match(/^(\d{1,2}):(\d{2})$/);
  if (!match) return 'TBD';
  const depAirport = bookingAirports.find(airport => airport.icao === depIcao);
  const arrAirport = bookingAirports.find(airport => airport.icao === arrIcao);
  if (!depAirport || !arrAirport) return 'TBD';
  const minutes = estimateBoardingPassFlightMinutes(depIcao, arrIcao) || HANKO_SCENIC_DURATION_MIN;
  const total = (Number(match[1]) * 60 + Number(match[2]) + minutes) % (24 * 60);
  return `${String(Math.floor(total / 60)).padStart(2, '0')}.${String(total % 60).padStart(2, '0')}`;
}

function assignedPassengerSeat(request, passenger) {
  const selected = String(request.seatPreference || '').trim().toUpperCase();
  if (selected && selected !== 'NO PREFERENCE') return selected;
  return Number(passenger.number || 1) % 2 === 0 ? 'REAR RIGHT' : 'REAR LEFT';
}

function boardingPassBaggage(request) {
  if (request.carryOnBags !== 'YES') return 'NO BAGGAGE DECLARED';
  return `${request.bagType || 'CARRY-ON'} / ${request.baggageWeightKg || '0'} KG`;
}

function icsEscape(value) {
  return String(value || '').replace(/\\/g, '\\\\').replace(/;/g, '\\;').replace(/,/g, '\\,').replace(/\r?\n/g, '\\n');
}

function bookingCalendarDateTime(date, time, addMinutes = 0) {
  const match = `${date || ''}T${time || ''}`.match(/^(\d{4})-(\d{2})-(\d{2})T(\d{1,2}):(\d{2})$/);
  if (!match) return null;
  const stamp = new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]), Number(match[4]), Number(match[5]) + addMinutes));
  return `${stamp.getUTCFullYear()}${String(stamp.getUTCMonth() + 1).padStart(2, '0')}${String(stamp.getUTCDate()).padStart(2, '0')}T${String(stamp.getUTCHours()).padStart(2, '0')}${String(stamp.getUTCMinutes()).padStart(2, '0')}00`;
}

function buildBoardingPassCalendar(request, passenger) {
  const start = bookingCalendarDateTime(request.requestDate, request.requestTime);
  const duration = estimateBoardingPassFlightMinutes(request.dep, request.arr) || 60;
  const end = bookingCalendarDateTime(request.requestDate, request.requestTime, duration);
  if (!start || !end) return null;
  const route = `${boardingPassAirportLabel(request.dep, request.depName)} to ${boardingPassAirportLabel(request.arr, request.arrName)}`;
  return [
    'BEGIN:VCALENDAR',
    'VERSION:2.0',
    'PRODID:-//Private Flight//Passenger Pass//EN',
    'CALSCALE:GREGORIAN',
    'BEGIN:VEVENT',
    `UID:${icsEscape(`${request.id}-${passenger.number || 1}@privateflight`)}`,
    `DTSTAMP:${new Date().toISOString().replace(/[-:]/g, '').replace(/\.\d{3}/, '')}`,
    `DTSTART;TZID=Europe/Helsinki:${start}`,
    `DTEND;TZID=Europe/Helsinki:${end}`,
    `SUMMARY:${icsEscape(`Private Flight ${request.id}`)}`,
    `LOCATION:${icsEscape(boardingPassGate(request.dep))}`,
    `DESCRIPTION:${icsEscape(`${route}\nPassenger: ${passenger.name || 'PRIVATE GUEST'}\nSeat: ${assignedPassengerSeat(request, passenger)}\nBaggage: ${boardingPassBaggage(request)}`)}`,
    'END:VEVENT',
    'END:VCALENDAR',
    ''
  ].join('\r\n');
}

function publicBoardingPassView(request, passenger) {
  const title = ['MR', 'MS', 'MX', 'DR'].includes(String(passenger.title || '').toUpperCase())
    ? `${String(passenger.title).toUpperCase()}. `
    : '';
  const passStatus = boardingPassStatus(request);
  return {
    reference: request.id,
    passenger: `${title}${passenger.name || 'PRIVATE GUEST'}`,
    passengerNumber: passenger.number || 1,
    from: boardingPassAirportLabel(request.dep, request.depName),
    to: boardingPassAirportLabel(request.arr, request.arrName),
    date: formatBoardingPassDate(request.requestDate),
    boardingTime: boardingPassBoardingTime(request.requestTime),
    flightTime: estimateBoardingPassFlightTime(request.dep, request.arr),
    aircraft: 'PA28-200R',
    seat: assignedPassengerSeat(request, passenger),
    gate: boardingPassGate(request.dep),
    passport: maskedPassport(passenger),
    dob: formatBoardingPassDate(passenger.dob),
    departureTime: formatBoardingPassTime(request.requestTime),
    arrivalTime: boardingPassArrivalTime(request.requestTime, request.dep, request.arr),
    baggage: boardingPassBaggage(request),
    checkIn: 'ARRIVE 20 MIN BEFORE DEPARTURE TIME',
    status: passStatus.label,
    statusTone: passStatus.tone
  };
}

async function createWalletPass(request, passenger) {
  const certificates = getWalletCertificates();
  if (!certificates) {
    const error = new Error('APPLE WALLET SIGNING NOT CONFIGURED');
    error.code = 'WALLET_NOT_CONFIGURED';
    throw error;
  }

  const { PKPass } = await import('passkit-generator');
  const serialNumber = `NG-${request.id}-${passenger.number || 1}`.replace(/[^A-Z0-9-]/gi, '').toUpperCase();
  const barcodeMessage = JSON.stringify({
    reference: request.id,
    passenger: passenger.number || 1,
    route: request.route,
    date: request.requestDate
  });
  const passProps = {
    formatVersion: 1,
    passTypeIdentifier: certificates.passTypeIdentifier,
    teamIdentifier: certificates.teamIdentifier,
    serialNumber,
    organizationName: certificates.organizationName,
    description: 'Private flight boarding pass',
    logoText: 'PRIVATE FLIGHT',
    foregroundColor: 'rgb(255, 255, 255)',
    backgroundColor: 'rgb(0, 0, 0)',
    labelColor: 'rgb(102, 255, 153)',
    groupingIdentifier: `NATGLOBE-${request.id}`,
    suppressStripShine: true,
    barcodes: [{
      format: 'PKBarcodeFormatQR',
      message: barcodeMessage,
      messageEncoding: 'iso-8859-1',
      altText: request.id
    }],
    boardingPass: {
      transitType: 'PKTransitTypeAir',
      headerFields: [{ key: 'flight', label: 'PRIVATE FLIGHT', value: request.id }],
      primaryFields: [
        { key: 'from', label: 'FROM', value: request.depName || request.dep || 'DEPARTURE' },
        { key: 'to', label: 'TO', value: request.arrName || request.arr || 'ARRIVAL' }
      ],
      secondaryFields: [
        { key: 'passenger', label: 'PASSENGER', value: passenger.name || 'PRIVATE GUEST' },
        { key: 'date', label: 'DATE', value: request.requestDate || 'TBD' }
      ],
      auxiliaryFields: [
        { key: 'boarding', label: 'BOARDING', value: boardingPassBoardingTime(request.requestTime) },
        { key: 'aircraft', label: 'AIRCRAFT', value: PUBLIC_AIRCRAFT_TYPE }
      ],
      backFields: [
        { key: 'reference', label: 'BOOKING REFERENCE', value: request.id },
        { key: 'luggage', label: 'LUGGAGE', value: request.carryOnBags === 'YES' ? `${request.bagType || 'DECLARED'} / ${request.baggageWeightKg || '0'} KG` : 'NO LUGGAGE DECLARED' },
        { key: 'notice', label: 'IMPORTANT', value: 'Private flight request. Final operation remains subject to pilot decision, weather, aircraft serviceability, and applicable rules.' }
      ]
    }
  };
  const pass = new PKPass({
    'pass.json': Buffer.from(JSON.stringify(passProps)),
    'icon.png': walletAsset('icon.png'),
    'icon@2x.png': walletAsset('icon@2x.png'),
    'icon@3x.png': walletAsset('icon@3x.png'),
    'logo.png': walletAsset('logo.png'),
    'logo@2x.png': walletAsset('logo@2x.png')
  }, {
    wwdr: certificates.wwdr,
    signerCert: certificates.signerCert,
    signerKey: certificates.signerKey,
    signerKeyPassphrase: certificates.signerKeyPassphrase
  }, {});
  return { buffer: pass.getAsBuffer(), serialNumber };
}

function publicFlightView(flight) {
  const bookedSeats = bookingRequests
    .filter(req => req.flightId === flight.id && req.status !== 'CANCELLED')
    .reduce((sum, req) => sum + req.seats, 0);
  const seatsAvailable = Math.max(0, flight.seatsAvailable - bookedSeats);

  return {
    ...flight,
    seatsAvailable,
    bookingMode: seatsAvailable > 0 ? 'REQUEST AVAILABLE' : 'WAITLIST'
  };
}

async function getBookingAirportCatalog() {
  return bookingAirports.map(airport => ({ ...airport, timeZone:bookingAirportTimeZone(airport) }));
}

async function getBookingAirport(icao) {
  const normalized = normalizeIcao(icao);
  const catalog = await getBookingAirportCatalog();
  return catalog.find(airport => airport.icao === normalized) || null;
}

function estimateBookingPrice(depAirport, arrAirport, seats, tripType) {
  if (!depAirport || !arrAirport) {
    return { perPassengerEur: 'TBD', totalEur: 'TBD', note: 'PILOT CONFIRMS' };
  }

  const roundtrip = tripType === 'ROUNDTRIP';
  const fixed = FIXED_BOOKING_ROUTE_PRICES[`${depAirport.icao}-${arrAirport.icao}`];
  if (fixed) {
    const perPassengerEur = roundtrip ? fixed.roundtrip : fixed.oneWay;
    return {
      perPassengerEur,
      totalEur: perPassengerEur * Math.max(1, seats),
      note: fixed.label
    };
  }

  return { perPassengerEur: 'ON REQUEST', totalEur: 'ON REQUEST', note: 'PRICE DETERMINED BY REQUEST' };
}

function normalizeBookingItineraryUpdate(body, fallbackTripType = 'ONE_WAY') {
  const depAirport = bookingAirports.find(airport => airport.icao === normalizeIcao(body?.dep));
  const arrAirport = bookingAirports.find(airport => airport.icao === normalizeIcao(body?.arr));
  if (!depAirport || !arrAirport) return { error: 'VALID DEPARTURE AND DESTINATION REQUIRED' };

  const tripType = body?.tripType === 'ROUNDTRIP' ? 'ROUNDTRIP' : fallbackTripType === 'ROUNDTRIP' ? 'ROUNDTRIP' : 'ONE_WAY';
  const flightExperience = normalizeBookingText(body?.flightExperience, 40);
  const isHankoScenic = flightExperience === HANKO_SCENIC_EXPERIENCE && depAirport.icao === 'EFHN' && arrAirport.icao === 'EFHN';
  const isHelsinkiCitySightseeing = depAirport.icao === 'EFHV' && arrAirport.icao === HELSINKI_CITY_SIGHTSEEING_CODE;
  const isLegacyHelsinkiCityScenic = ['EFHV', 'EFNU'].includes(depAirport.icao) && depAirport.icao === arrAirport.icao;
  const isHelsinkiCityScenic = (isHelsinkiCitySightseeing || isLegacyHelsinkiCityScenic) && (!flightExperience || flightExperience === HELSINKI_CITY_SCENIC_EXPERIENCE);
  if (depAirport.icao === arrAirport.icao && !isHankoScenic && !isHelsinkiCityScenic) return { error: 'CHOOSE DIFFERENT DEPARTURE AND DESTINATION OR SELECT A SCENIC FLIGHT' };

  const normalizedExperience = isHankoScenic ? HANKO_SCENIC_EXPERIENCE : isHelsinkiCityScenic ? HELSINKI_CITY_SCENIC_EXPERIENCE : '';
  const requestedScenicVariant = normalizeBookingText(body?.scenicVariant, 10).toUpperCase();
  const scenicVariant = isHelsinkiCityScenic
    ? (requestedScenicVariant === HELSINKI_NIGHT_VARIANT ? HELSINKI_NIGHT_VARIANT : HELSINKI_DAY_VARIANT)
    : '';
  const normalizedTripType = normalizedExperience ? 'ONE_WAY' : tripType;
  const title = isHankoScenic
    ? 'Hanko Regatta scenic overflight'
    : isHelsinkiCityScenic
      ? `Helsinki ${scenicVariant === HELSINKI_NIGHT_VARIANT ? 'night' : 'day'} scenic flight`
      : `${depAirport.city} to ${arrAirport.city}`;

  return {
    depAirport,
    arrAirport,
    tripType: normalizedTripType,
    flightExperience: normalizedExperience,
    scenicVariant,
    flightTitle: title,
    estimatedFlightMinutes: estimateBoardingPassFlightMinutes(depAirport.icao, arrAirport.icao) || null
  };
}

function applyBookingItineraryUpdate(request, update) {
  const previousRoute = `${request.dep || '---'}-${request.arr || '---'}`;
  const previousTitle = request.flightTitle || previousRoute;
  const priceEstimate = estimateBookingPrice(update.depAirport, update.arrAirport, request.seats || 1, update.tripType);

  request.flightTitle = update.flightTitle;
  request.route = `${update.depAirport.icao}-${update.arrAirport.icao}`;
  request.dep = update.depAirport.icao;
  request.arr = update.arrAirport.icao;
  request.depName = update.depAirport.name;
  request.arrName = update.arrAirport.name;
  request.tripType = update.tripType;
  request.flightExperience = update.flightExperience;
  request.scenicVariant = update.scenicVariant;
  request.costPerSeatEur = priceEstimate.perPassengerEur;
  request.estimatedTotalEur = priceEstimate.totalEur;
  request.priceNote = priceEstimate.note;
  request.estimatedFlightMinutes = update.estimatedFlightMinutes;

  if (update.flightExperience && request.returnDate) {
    request.returnDate = '';
    request.returnTime = '';
    request.returnPlan = '';
  }

  return `${previousTitle} / ${previousRoute} -> ${request.flightTitle} / ${request.route}`;
}

function formatBookingMessage(request) {
  const passengerLines = request.manualFlight
    ? ['PILOT-ONLY MANUAL FLIGHT FILE / NO PASSENGER DATA']
    : (request.passengers?.length ? request.passengers : [{
    number: 1,
    name: request.name,
    weightKg: request.weightKg,
    dob: request.dob,
    nationalId: request.nationalId,
    email: request.email,
    phone: request.phone
  }]).flatMap(passenger => [
    `PAX${passenger.number || 1} ${String(passenger.name || 'NIL').toUpperCase()}   WT ${passenger.weightKg || 'NIL'}KG`,
    `DOB ${passenger.dob || 'NIL'}   PPT CTRY ${passenger.passportCountry || 'NIL'}   ID ${passenger.nationalId || 'NIL'}   TEL ${passenger.phone || 'NIL'}   EMAIL ${passenger.email || 'NIL'}`
  ]);

  const bagType = String(request.bagType || '').replace(/\s*\/\s*$/, '').trim();
  const extras = String(request.extras || '').trim();
  const extrasNote = String(request.extrasNotes || '').trim();
  const emergency = request.emergencyName || request.emergencyPhone
    ? `EMERG ${request.emergencyName || 'NIL'} / ${request.emergencyPhone || 'NIL'}`
    : null;
  const returnLine = request.tripType === 'ROUNDTRIP'
    ? `RETURN ${request.returnDate || 'DATE TBD'} ${request.returnTime || 'TIME TBD'}   TRAVELLERS ${request.returnPlan || request.returnFlexibility || 'TO BE CONFIRMED'}`
    : null;
  return [
    'PRIVATE FLIGHT OPERATIONS REQUEST',
    '------------------------',
    `REF ${request.id}   STATUS ${request.status}`,
    `FLT ${request.flightId}   ${request.dep}-${request.arr}   ${request.requestDate} ${request.requestTime}`,
    `TITLE ${String(request.flightTitle || 'CUSTOM ROUTE').toUpperCase()}`,
    `A/C ${String(request.aircraft || AIRCRAFT_PROFILE.registration + ' / ' + AIRCRAFT_PROFILE.type).toUpperCase()}`,
    `CREW CMD ${request.crew?.commander || 'UNASSIGNED'}   SIC ${request.crew?.secondary || 'NONE'}`,
    `PAX COUNT ${request.manualFlight ? 0 : request.seats}`,
    ...passengerLines,
    emergency,
    returnLine,
    request.carryOnBags === 'YES' ? `BAG YES   WT ${request.baggageWeightKg || '0'}KG   PWRBANK ${request.powerBanks || 'NO'}` : null,
    request.carryOnBags === 'YES' && bagType ? `BAG TYPE ${bagType}` : null,
    request.seatPreference && request.seatPreference !== 'NO PREFERENCE' ? `SEAT PREF ${request.seatPreference}` : null,
    extras ? `EXTRAS ${extras}${extrasNote ? `   RMK ${extrasNote}` : ''}` : null,
    `TRIP ${request.tripType === 'ROUNDTRIP' ? 'ROUNDTRIP' : 'ONE WAY'}   PRICE EUR ${request.costPerSeatEur || 'TBD'} / PAX   TOTAL EUR ${request.estimatedTotalEur || 'TBD'}`,
    `PRICE NOTE ${request.priceNote || 'PILOT CONFIRMS FINAL PRICE'}`,
    `PILOT DECISION ${request.pilotDecision || 'PENDING'}   PAYMENT ${request.paymentStatus || 'UNPAID'}`,
    request.message ? `RMK ${request.message}` : null,
    'END OF MESSAGE'
  ].filter(Boolean).join('\n');
}

function haversineKm(a, b) {
  const R = 6371;
  const dLat = ((b.lat - a.lat) * Math.PI) / 180;
  const dLon = ((b.lon - a.lon) * Math.PI) / 180;
  const lat1 = (a.lat * Math.PI) / 180;
  const lat2 = (b.lat * Math.PI) / 180;

  const x =
    Math.sin(dLat / 2) ** 2 +
    Math.cos(lat1) * Math.cos(lat2) * Math.sin(dLon / 2) ** 2;

  return 2 * R * Math.asin(Math.sqrt(x));
}

function kmToNm(km) {
  return km / 1.852;
}

function formatNm(km) {
  if (km == null || Number.isNaN(km)) return null;
  return Math.round(kmToNm(km));
}

function parseCsv(csvText) {
  const rows = [];
  let row = [];
  let cell = '';
  let inQuotes = false;

  for (let i = 0; i < csvText.length; i++) {
    const ch = csvText[i];
    const next = csvText[i + 1];

    if (ch === '"') {
      if (inQuotes && next === '"') {
        cell += '"';
        i++;
      } else {
        inQuotes = !inQuotes;
      }
      continue;
    }

    if (ch === ',' && !inQuotes) {
      row.push(cell);
      cell = '';
      continue;
    }

    if ((ch === '\n' || ch === '\r') && !inQuotes) {
      if (ch === '\r' && next === '\n') i++;
      row.push(cell);
      if (row.some(value => value !== '')) rows.push(row);
      row = [];
      cell = '';
      continue;
    }

    cell += ch;
  }

  if (cell.length || row.length) {
    row.push(cell);
    if (row.some(value => value !== '')) rows.push(row);
  }

  if (!rows.length) return [];

  const headers = rows[0];
  return rows.slice(1).map(cols => {
    const obj = {};
    for (let i = 0; i < headers.length; i++) {
      obj[headers[i]] = cols[i] ?? '';
    }
    return obj;
  });
}

let ledgerAirports=[];
function normalizeAirportRow(row,global=false) {
  const icao = String(row.gps_code || row.ident || '')
    .trim()
    .toUpperCase();

  const lat = Number(row.latitude_deg);
  const lon = Number(row.longitude_deg);
  const elevationFt = Number(row.elevation_ft);
  const country = String(row.iso_country || '').trim().toUpperCase();

  if (!/^[A-Z]{4}$/.test(icao)) return null;
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return null;
  if (!global && !EUROPE_COUNTRIES.has(country)) return null;

  return {
    icao,
    name: String(row.name || '').trim(),
    municipality: String(row.municipality || '').trim(),
    country,
    type: String(row.type || '').trim(),
    lat,
    lon,
    elevationFt: Number.isFinite(elevationFt) ? elevationFt : null
  };
}

function getBundledAirportFallback() {
  return (bundledAirports || [])
    .filter(a => a && /^[A-Z]{4}$/.test(String(a.icao || '').toUpperCase()))
    .filter(a => Number.isFinite(Number(a.lat)) && Number.isFinite(Number(a.lon)))
    .map(a => ({
      icao: String(a.icao).toUpperCase(),
      name: String(a.name || '').trim(),
      municipality: String(a.city || '').trim(),
      country: String(a.country || '').trim().toUpperCase(),
      type: String(a.type || 'airport').trim(),
      lat: Number(a.lat),
      lon: Number(a.lon),
      elevationFt: Number.isFinite(Number(a.elevationFt)) ? Number(a.elevationFt) : null
    }))
    .filter(a => EUROPE_COUNTRIES.has(a.country));
}

async function fetchWithTimeout(url, options = {}, timeoutMs = 5000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);

  try {
    return await fetch(url, {
      ...options,
      signal: controller.signal
    });
  } finally {
    clearTimeout(timer);
  }
}

async function fetchCsvAirports(url) {
  const res = await fetchWithTimeout(
    url,
    { headers: { 'User-Agent': 'NatGlobeAviation/1.0' } },
    FETCH_TIMEOUT_AIRPORT_DB_MS
  );

  if (!res.ok) {
    throw new Error(`AIRPORT DB HTTP ${res.status}`);
  }

  const csv = await res.text();
  const records=parseCsv(csv).map(row=>normalizeAirportRow(row,true)).filter(Boolean);
  // Keep the existing dispatch search scoped to Europe; reuse this download
  // for transatlantic logbook history without sending private routes off-site.
  ledgerAirports=records.filter(a=>!EUROPE_COUNTRIES.has(a.country));
  return records.filter(a=>EUROPE_COUNTRIES.has(a.country));
}

function normalizeRunwayEndIdent(value) {
  return String(value || '')
    .trim()
    .toUpperCase()
    .replace(/\s+/g, '');
}

function normalizeSurface(value) {
  return String(value || '')
    .trim()
    .toUpperCase();
}

function roundMaybe(value, digits = 2) {
  if (!Number.isFinite(value)) return null;
  const factor = 10 ** digits;
  return Math.round(value * factor) / factor;
}

function isValidRunwayIdent(value) {
  return RUNWAY_IDENT_RE.test(String(value || '').trim());
}

function computeDirectionalSlopePct(startElevationFt, oppositeElevationFt, lengthFt, fallbackSlopePct = null) {
  if (
    Number.isFinite(startElevationFt) &&
    Number.isFinite(oppositeElevationFt) &&
    Number.isFinite(lengthFt) &&
    lengthFt > 0
  ) {
    return roundMaybe(((oppositeElevationFt - startElevationFt) / lengthFt) * 100, 2);
  }

  return Number.isFinite(fallbackSlopePct) ? roundMaybe(fallbackSlopePct, 2) : null;
}

function normalizeRunwayRow(row) {
  const airportIcao = normalizeIcao(row.airport_ident || '');
  if (!airportIcao) return null;

  const lengthFt = Number(row.length_ft);
  const widthFt = Number(row.width_ft);
  const csvSlopePct = Number(row.slope);
  const surface = normalizeSurface(row.surface);

  const leIdent = normalizeRunwayEndIdent(row.le_ident);
  const heIdent = normalizeRunwayEndIdent(row.he_ident);

  const leHeading = Number(row.le_heading_degT);
  const heHeading = Number(row.he_heading_degT);

  const leElevationFt = Number(row.le_elevation_ft);
  const heElevationFt = Number(row.he_elevation_ft);

  const leDisplacedFt = Number(row.le_displaced_threshold_ft);
  const heDisplacedFt = Number(row.he_displaced_threshold_ft);

  const normalizedLengthFt = Number.isFinite(lengthFt) ? Math.round(lengthFt) : null;
  const normalizedCsvSlopePct = Number.isFinite(csvSlopePct) ? roundMaybe(csvSlopePct, 2) : null;

  const le = isValidRunwayIdent(leIdent) ? {
    ident: leIdent,
    headingDegT: Number.isFinite(leHeading) ? Math.round(leHeading) : null,
    elevationFt: Number.isFinite(leElevationFt) ? Math.round(leElevationFt) : null,
    displacedThresholdFt: Number.isFinite(leDisplacedFt) ? Math.round(leDisplacedFt) : 0
  } : null;

  const he = isValidRunwayIdent(heIdent) ? {
    ident: heIdent,
    headingDegT: Number.isFinite(heHeading) ? Math.round(heHeading) : null,
    elevationFt: Number.isFinite(heElevationFt) ? Math.round(heElevationFt) : null,
    displacedThresholdFt: Number.isFinite(heDisplacedFt) ? Math.round(heDisplacedFt) : 0
  } : null;

  return {
    airportIcao,
    airportRef: String(row.airport_ref || '').trim(),
    lengthFt: normalizedLengthFt,
    widthFt: Number.isFinite(widthFt) ? Math.round(widthFt) : null,
    surface,
    csvSlopePct: normalizedCsvSlopePct,
    le,
    he
  };
}

async function fetchCsvRunways(url) {
  const res = await fetchWithTimeout(
    url,
    { headers: { 'User-Agent': 'NatGlobeAviation/1.0' } },
    FETCH_TIMEOUT_AIRPORT_DB_MS
  );

  if (!res.ok) {
    throw new Error(`RUNWAY DB HTTP ${res.status}`);
  }

  const csv = await res.text();
  return parseCsv(csv)
    .map(normalizeRunwayRow)
    .filter(Boolean);
}

function normalizeNavaidRow(row) {
  const ident = String(row.ident || '').trim().toUpperCase();
  const country = String(row.iso_country || '').trim().toUpperCase();
  const lat = Number(row.latitude_deg);
  const lon = Number(row.longitude_deg);
  const elevationFt = Number(row.elevation_ft);
  const frequencyKhz = Number(row.frequency_khz);

  if (!/^[A-Z0-9]{2,8}$/.test(ident)) return null;
  if (!EUROPE_COUNTRIES.has(country)) return null;
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return null;

  return {
    ident,
    name: String(row.name || '').trim(),
    type: String(row.type || 'NAVAID').trim().toUpperCase(),
    country,
    lat,
    lon,
    elevationFt: Number.isFinite(elevationFt) ? Math.round(elevationFt) : null,
    frequencyKhz: Number.isFinite(frequencyKhz) ? frequencyKhz : null,
    associatedAirport: String(row.associated_airport || '').trim().toUpperCase()
  };
}

async function fetchCsvNavaids(url) {
  const res = await fetchWithTimeout(
    url,
    { headers: { 'User-Agent': 'NatGlobeAviation/1.0' } },
    FETCH_TIMEOUT_AIRPORT_DB_MS
  );

  if (!res.ok) throw new Error(`NAVAID DB HTTP ${res.status}`);

  const csv = await res.text();
  return parseCsv(csv).map(normalizeNavaidRow).filter(Boolean);
}

async function loadAirportDatabase() {
  const now = Date.now();

  if (airportDbCache.data && now - airportDbCache.loadedAt < AIRPORT_DB_TTL_MS) {
    return airportDbCache.data;
  }

  if (airportDbCache.promise) {
    return airportDbCache.promise;
  }

  airportDbCache.promise = (async () => {
    try {
      const remoteAirports = await fetchCsvAirports(OURAIRPORTS_CSV_URL);
      const mergedMap = new Map();

      for (const apt of [...getBundledAirportFallback(), ...remoteAirports]) {
        if (!mergedMap.has(apt.icao)) mergedMap.set(apt.icao, apt);
      }

      const data = Array.from(mergedMap.values());
      airportDbCache.data = data;
      airportDbCache.loadedAt = Date.now();
      airportDbCache.promise = null;
      console.log(`Loaded airport DB: ${data.length} European aerodromes`);
      return data;
    } catch (err) {
      console.warn('Failed to load remote airport DB, using bundled fallback:', err.message);
      const data = getBundledAirportFallback();
      airportDbCache.data = data;
      airportDbCache.loadedAt = Date.now();
      airportDbCache.promise = null;
      return data;
    }
  })();

  return airportDbCache.promise;
}

async function loadRunwayDatabase() {
  const now = Date.now();

  if (runwayDbCache.data && now - runwayDbCache.loadedAt < AIRPORT_DB_TTL_MS) {
    return runwayDbCache.data;
  }

  if (runwayDbCache.promise) {
    return runwayDbCache.promise;
  }

  runwayDbCache.promise = (async () => {
    try {
      const airportDb = await loadAirportDatabase();
      const europeIcaoSet = new Set(airportDb.map(a => a.icao));

      const remoteRunways = await fetchCsvRunways(OURAIRPORTS_RUNWAYS_CSV_URL);
      const data = remoteRunways.filter(r => europeIcaoSet.has(r.airportIcao));

      runwayDbCache.data = data;
      runwayDbCache.loadedAt = Date.now();
      runwayDbCache.promise = null;
      console.log(`Loaded runway DB: ${data.length} European runway records`);
      return data;
    } catch (err) {
      console.warn('Failed to load runway DB:', err.message);
      const data = [];
      runwayDbCache.data = data;
      runwayDbCache.loadedAt = Date.now();
      runwayDbCache.promise = null;
      return data;
    }
  })();

  return runwayDbCache.promise;
}

async function loadNavaidDatabase() {
  const now = Date.now();
  if (navaidDbCache.data && now - navaidDbCache.loadedAt < AIRPORT_DB_TTL_MS) return navaidDbCache.data;
  if (navaidDbCache.promise) return navaidDbCache.promise;

  navaidDbCache.promise = (async () => {
    try {
      const data = await fetchCsvNavaids(OURAIRPORTS_NAVAIDS_CSV_URL);
      navaidDbCache.data = data;
      navaidDbCache.loadedAt = Date.now();
      navaidDbCache.promise = null;
      console.log(`Loaded navaid reference DB: ${data.length} European records`);
      return data;
    } catch (err) {
      console.warn('Failed to load navaid reference DB:', err.message);
      navaidDbCache.data = [];
      navaidDbCache.loadedAt = Date.now();
      navaidDbCache.promise = null;
      return [];
    }
  })();

  return navaidDbCache.promise;
}

async function searchNavigationReference(query) {
  const normalized = String(query || '').trim().toUpperCase().slice(0, 40);
  if (normalized.length < 2) return [];

  const [airports, navaids] = await Promise.all([loadAirportDatabase(), loadNavaidDatabase()]);
  const score = item => {
    const ident = String(item.ident || item.icao || '').toUpperCase();
    const name = String(item.name || '').toUpperCase();
    if (ident === normalized) return 0;
    if (ident.startsWith(normalized)) return 1;
    if (name.startsWith(normalized)) return 2;
    if (ident.includes(normalized)) return 3;
    return 4;
  };
  const airportResults = airports
    .filter(airport => `${airport.icao} ${airport.name} ${airport.municipality}`.toUpperCase().includes(normalized))
    .map(airport => ({
      kind: 'AIRPORT',
      ident: airport.icao,
      name: airport.name,
      detail: [airport.municipality, airport.country].filter(Boolean).join(' / '),
      lat: airport.lat,
      lon: airport.lon,
      source: 'OURAIRPORTS REFERENCE'
    }));
  const navaidResults = navaids
    .filter(navaid => `${navaid.ident} ${navaid.name} ${navaid.type} ${navaid.associatedAirport}`.toUpperCase().includes(normalized))
    .map(navaid => ({
      kind: 'NAVAID',
      ident: navaid.ident,
      name: navaid.name,
      detail: [navaid.type, navaid.frequencyKhz ? `${navaid.frequencyKhz} KHZ` : '', navaid.associatedAirport].filter(Boolean).join(' / '),
      lat: navaid.lat,
      lon: navaid.lon,
      source: 'OURAIRPORTS REFERENCE'
    }));

  return [...airportResults, ...navaidResults]
    .sort((a, b) => score(a) - score(b) || a.ident.localeCompare(b.ident))
    .slice(0, 24);
}

async function findAirportByIcao(icao) {
  const airportDb = await loadAirportDatabase();
  return airportDb.find(a => a.icao === icao) || null;
}

function buildRunwayDirectionEntry(airport, parentRunway, end, oppositeEnd) {
  if (!end?.ident || !isValidRunwayIdent(end.ident)) return null;

  const totalLengthFt = Number.isFinite(parentRunway.lengthFt) ? parentRunway.lengthFt : null;
  const displacedFt = Number.isFinite(end.displacedThresholdFt) ? end.displacedThresholdFt : 0;

  const ldaFt = Number.isFinite(totalLengthFt)
    ? Math.max(0, totalLengthFt - displacedFt)
    : null;

  const elevationFt = Number.isFinite(end.elevationFt)
    ? end.elevationFt
    : (Number.isFinite(airport?.elevationFt) ? airport.elevationFt : null);

  const oppositeElevationFt = Number.isFinite(oppositeEnd?.elevationFt) ? oppositeEnd.elevationFt : null;

  return {
    airport: airport?.icao || parentRunway.airportIcao,
    ident: end.ident,
    heading: Number.isFinite(end.headingDegT) ? end.headingDegT : null,
    reciprocalIdent: oppositeEnd?.ident || '',
    lengthFt: totalLengthFt,
    toraFt: totalLengthFt,
    ldaFt,
    elevationFt,
    slopePct: computeDirectionalSlopePct(
      elevationFt,
      oppositeElevationFt,
      totalLengthFt,
      parentRunway.csvSlopePct
    ),
    surface: parentRunway.surface || '',
    widthFt: Number.isFinite(parentRunway.widthFt) ? parentRunway.widthFt : null
  };
}

async function getAirportRunways(icao) {
  const normalizedIcao = normalizeIcao(icao);
  if (!normalizedIcao) return [];

  const [airport, runwayDb] = await Promise.all([
    findAirportByIcao(normalizedIcao),
    loadRunwayDatabase()
  ]);

  if (!airport) return [];

  const deduped = new Map();

  for (const parentRunway of runwayDb.filter(r => r.airportIcao === normalizedIcao)) {
    const directions = [
      buildRunwayDirectionEntry(airport, parentRunway, parentRunway.le, parentRunway.he),
      buildRunwayDirectionEntry(airport, parentRunway, parentRunway.he, parentRunway.le)
    ].filter(Boolean);

    for (const direction of directions) {
      if (!deduped.has(direction.ident)) {
        deduped.set(direction.ident, direction);
      }
    }
  }

  return Array.from(deduped.values()).sort((a, b) => {
    const aNum = parseInt(String(a.ident).replace(/[^\d]/g, ''), 10);
    const bNum = parseInt(String(b.ident).replace(/[^\d]/g, ''), 10);

    if (Number.isFinite(aNum) && Number.isFinite(bNum) && aNum !== bNum) {
      return aNum - bNum;
    }

    return String(a.ident).localeCompare(String(b.ident));
  });
}

async function findRunwayDirection(icao, ident) {
  const runwayIdent = normalizeRunwayEndIdent(ident);
  if (!normalizeIcao(icao) || !runwayIdent) return null;

  const runways = await getAirportRunways(icao);
  return runways.find(r => r.ident === runwayIdent) || null;
}

async function getNearbyAirports(icao, limit = FALLBACK_SEARCH_LIMIT) {
  const airportDb = await loadAirportDatabase();
  const target = airportDb.find(a => a.icao === icao);

  if (!target) return [];

  return airportDb
    .filter(a => a.icao !== icao)
    .map(a => {
      const distanceKm = haversineKm(target, a);
      return {
        ...a,
        distanceKm,
        distanceNm: formatNm(distanceKm)
      };
    })
    .sort((a, b) => a.distanceKm - b.distanceKm)
    .slice(0, limit);
}

async function getMetar(icao) {
  return (await stationWeather.get('metar', icao)).raw || null;
}

async function getTaf(icao) {
  return (await stationWeather.get('taf', icao)).raw || null;
}

async function getNearestOfficial(fetchFn, requestedIcao) {
  const nearby = await getNearbyAirports(requestedIcao, FALLBACK_SEARCH_LIMIT);

  for (let i = 0; i < nearby.length; i += FALLBACK_BATCH_SIZE) {
    const batch = nearby.slice(i, i + FALLBACK_BATCH_SIZE);

    const results = await Promise.all(
      batch.map(async (apt) => {
        const found = await fetchFn(apt.icao);
        if (!found) return null;

        return {
          text: found,
          source: apt.icao,
          fallback: true,
          distanceKm: apt.distanceKm,
          distanceNm: apt.distanceNm
        };
      })
    );

    const firstHit = results.find(Boolean);
    if (firstHit) return firstHit;
  }

  return {
    text: 'NOT AVAILABLE',
    source: null,
    fallback: false,
    distanceKm: null,
    distanceNm: null
  };
}

function parseWindKt(metar) {
  const gustMatch = metar.match(/\b(\d{3}|VRB)(\d{2,3})G(\d{2,3})KT\b/);
  if (gustMatch) {
    return {
      speed: parseInt(gustMatch[2], 10),
      gust: parseInt(gustMatch[3], 10)
    };
  }

  const basicMatch = metar.match(/\b(\d{3}|VRB)(\d{2,3})KT\b/);
  if (basicMatch) {
    return {
      speed: parseInt(basicMatch[2], 10),
      gust: null
    };
  }

  return null;
}

function parseWindDetailed(metar) {
  const gustMatch = String(metar || '').match(/\b(\d{3}|VRB)(\d{2,3})G(\d{2,3})KT\b/);
  if (gustMatch) {
    return {
      raw: gustMatch[0],
      direction: gustMatch[1] === 'VRB' ? null : parseInt(gustMatch[1], 10),
      speed: parseInt(gustMatch[2], 10),
      gust: parseInt(gustMatch[3], 10),
      variable: gustMatch[1] === 'VRB'
    };
  }

  const basicMatch = String(metar || '').match(/\b(\d{3}|VRB)(\d{2,3})KT\b/);
  if (basicMatch) {
    return {
      raw: basicMatch[0],
      direction: basicMatch[1] === 'VRB' ? null : parseInt(basicMatch[1], 10),
      speed: parseInt(basicMatch[2], 10),
      gust: null,
      variable: basicMatch[1] === 'VRB'
    };
  }

  return null;
}

function parseVisibility(metar) {
  const visMatch = currentMetarConditions(metar).match(/(?:^|\s)(\d{4})(?:NDV)?(?=\s|$)/);
  if (!visMatch) return null;

  const value = parseInt(visMatch[1], 10);
  if (Number.isNaN(value)) return null;

  return value;
}

function parseWeatherPhenomena(metar) {
  const phenomena = [];
  const tokens = ['FG', 'BR', 'RA', 'SN', 'TS', 'DZ', 'FZRA', 'SHRA', 'SHSN'];

  for (const token of tokens) {
    if (metar.includes(token)) phenomena.push(token);
  }

  return phenomena;
}

function parseCloudBase(metar) {
  const cloudRegex = /\b(FEW|SCT|BKN|OVC)(\d{3})\b/g;
  let match;
  let lowest = null;

  while ((match = cloudRegex.exec(metar)) !== null) {
    const base = parseInt(match[2], 10) * 100;
    if (!Number.isNaN(base)) {
      if (lowest === null || base < lowest) lowest = base;
    }
  }

  return lowest;
}

function currentMetarConditions(metar) {
  return String(metar || '')
    .toUpperCase()
    .split(/\s+(?:TEMPO|BECMG|NOSIG|RMK)\b/, 1)[0]
    .trim();
}

function parseMetarVisibilityMiles(metar) {
  const text = currentMetarConditions(metar);
  if (!text) return null;
  if (/\bCAVOK\b/.test(text)) return 6.2;

  const smMatch = text.match(/(?:^|\s)([PM]?)(?:(\d+)\s+)?(\d+)(?:\/(\d+))?SM\b/);
  if (smMatch) {
    const denominator=Number(smMatch[4] || 1);
    if(!denominator) return null;
    const bound=Number(smMatch[2] || 0)+Number(smMatch[3])/denominator;
    // Use the qualifier solely to place a bound at the correct category threshold.
    return bound+(smMatch[1]==='M'?-0.000001:smMatch[1]==='P'?0.000001:0);
  }

  const visibilityM = parseVisibility(text);
  return Number.isFinite(visibilityM) ? visibilityM / 1609.344 : null;
}

function parseMetarCeilingFt(metar) {
  const text = currentMetarConditions(metar);
  let lowest = null;
  const ceilingRegex = /\b(BKN|OVC|VV)(\d{3})(?:CB|TCU)?\b/g;
  let match;

  while ((match = ceilingRegex.exec(text)) !== null) {
    const feet = Number(match[2]) * 100;
    if (Number.isFinite(feet) && (lowest === null || feet < lowest)) lowest = feet;
  }

  return lowest;
}

function getMetarFlightCategory(metar) {
  const text = String(metar || '').trim().toUpperCase();
  if (!text || text === 'NOT AVAILABLE') return 'NO DATA';

  const visibilityMiles = parseMetarVisibilityMiles(text);
  const ceilingFt = parseMetarCeilingFt(text);
  if (visibilityMiles === null && ceilingFt === null && !/\b(CAVOK|SKC|CLR|NSC|NCD)\b/.test(text)) return 'UNKNOWN';
  if ((visibilityMiles !== null && visibilityMiles < 1) || (ceilingFt !== null && ceilingFt < 500)) return 'LIFR';
  if ((visibilityMiles !== null && visibilityMiles < 3) || (ceilingFt !== null && ceilingFt < 1000)) return 'IFR';
  if ((visibilityMiles !== null && visibilityMiles <= 5) || (ceilingFt !== null && ceilingFt <= 3000)) return 'MVFR';
  // Do not infer clear skies from absence of a decoded ceiling.
  const current=currentMetarConditions(text);
  if (visibilityMiles===null || /\b(?:BKN|OVC|VV)\/{3}/.test(current)) return 'UNKNOWN';
  return ceilingFt!==null || /\b(?:CAVOK|SKC|CLR|NSC|NCD|(?:FEW|SCT)\d{3}(?:CB|TCU)?)\b/.test(current) ? 'VFR' : 'UNKNOWN';
}

function getMetarObservationData(metar, now = new Date()) {
  const match = String(metar || '').toUpperCase().match(/\b(\d{2})(\d{2})(\d{2})Z\b/);
  if (!match) return { observedAt: null, ageMinutes: null };

  const day = Number(match[1]);
  const hour = Number(match[2]);
  const minute = Number(match[3]);
  if (day < 1 || day > 31 || hour > 23 || minute > 59) return { observedAt: null, ageMinutes: null };

  let observed = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), day, hour, minute));
  if (observed.getTime() > now.getTime() + (36 * 60 * 60 * 1000)) {
    observed = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth() - 1, day, hour, minute));
  }

  const ageMinutes = Math.max(0, Math.round((now.getTime() - observed.getTime()) / 60000));
  return {
    observedAt: observed.toISOString(),
    ageMinutes
  };
}

function parseTemperatureC(metar) {
  const match = metar.match(/\b(M?\d{2})\/(M?\d{2})\b/);
  if (!match) return null;

  const raw = match[1];
  const isMinus = raw.startsWith('M');
  const num = parseInt(raw.replace('M', ''), 10);

  if (Number.isNaN(num)) return null;
  return isMinus ? -num : num;
}

function parseDewpointC(metar) {
  const match = String(metar || '').match(/\b(M?\d{2})\/(M?\d{2})\b/);
  if (!match) return null;

  const raw = match[2];
  const value = parseInt(raw.replace('M', ''), 10);
  if (!Number.isFinite(value)) return null;
  return raw.startsWith('M') ? -value : value;
}

function parseQnhHpa(metar) {
  const match = String(metar || '').match(/\bQ(\d{4})\b/);
  if (!match) return null;

  const value = parseInt(match[1], 10);
  return Number.isFinite(value) ? value : null;
}

function hpaToInHg(hpa) {
  if (!Number.isFinite(hpa)) return null;
  return Math.round((hpa * 0.0295299830714) * 100) / 100;
}

function computePressureAltitudeFt(elevationFt, qnhHpa) {
  if (!Number.isFinite(elevationFt) || !Number.isFinite(qnhHpa)) return null;
  return Math.round(elevationFt + ((1013.25 - qnhHpa) * 27));
}

function computeDensityAltitudeFt(elevationFt, oatC, qnhHpa) {
  if (!Number.isFinite(elevationFt) || !Number.isFinite(oatC) || !Number.isFinite(qnhHpa)) {
    return null;
  }

  const pressureAltitudeFt = computePressureAltitudeFt(elevationFt, qnhHpa);
  if (!Number.isFinite(pressureAltitudeFt)) return null;

  const isaTempC = 15 - (2 * (pressureAltitudeFt / 1000));
  return Math.round(pressureAltitudeFt + (120 * (oatC - isaTempC)));
}

function normalizeDegrees(deg) {
  if (!Number.isFinite(deg)) return null;
  let value = deg % 360;
  if (value < 0) value += 360;
  return value;
}

function computeWindComponents(windDirectionDeg, windSpeedKt, runwayHeadingDeg) {
  if (!Number.isFinite(windDirectionDeg) || !Number.isFinite(windSpeedKt) || !Number.isFinite(runwayHeadingDeg)) {
    return {
      headwindKt: null,
      crosswindKt: null
    };
  }

  const diffDeg = normalizeDegrees(windDirectionDeg - runwayHeadingDeg);
  const angleRad = (diffDeg * Math.PI) / 180;

  return {
    headwindKt: Math.round(windSpeedKt * Math.cos(angleRad)),
    crosswindKt: Math.round(Math.abs(windSpeedKt * Math.sin(angleRad)))
  };
}

function arrivalNeedsAlternate(wx) {
  if (!wx || !wx.metar || wx.metar === 'NOT AVAILABLE') return false;

  const metar = String(wx.metar);
  const wind = parseWindKt(metar);
  const vis = parseVisibility(metar);
  const phenomena = parseWeatherPhenomena(metar);
  const cloudBase = parseCloudBase(metar);

  if (vis !== null && vis < 5000) return true;
  if (cloudBase !== null && cloudBase <= 1000) return true;
  if (phenomena.includes('TS') || phenomena.includes('FG')) return true;
  if (wind?.gust && wind.gust >= 25) return true;

  return false;
}

function pushUnique(remarks, value) {
  if (!remarks.includes(value)) remarks.push(value);
}

function generateAutoRemark(data) {
  if (data.remarks) return data.remarks;

  const remarks = [];

  function inspect(wx) {
    if (!wx || !wx.metar || wx.metar === 'NOT AVAILABLE') return;

    const metar = String(wx.metar);
    const wind = parseWindKt(metar);
    const vis = parseVisibility(metar);
    const phenomena = parseWeatherPhenomena(metar);
    const cloudBase = parseCloudBase(metar);
    const tempC = parseTemperatureC(metar);

    if (vis !== null) {
      if (vis < 1500) {
        pushUnique(remarks, 'VERY LOW VIS');
      } else if (vis < 2000) {
        pushUnique(remarks, 'POOR VIS');
      } else if (vis < 5000) {
        pushUnique(remarks, 'LOW VIS');
      }
    }

    if (wind) {
      if (wind.gust && wind.gust >= 25) {
        pushUnique(remarks, `GUSTS ${wind.gust}KT`);
      } else if (wind.speed >= 20) {
        pushUnique(remarks, 'STRONG WIND');
      }

      if (wind.gust && wind.gust - wind.speed >= 10) {
        pushUnique(remarks, 'GUST SPREAD');
      }
    }

    if (cloudBase !== null) {
      if (cloudBase <= 500) {
        pushUnique(remarks, 'VERY LOW CEILING');
      } else if (cloudBase <= 2000) {
        pushUnique(remarks, 'LOW CEILING');
      }
    }

    if (phenomena.includes('TS')) {
      pushUnique(remarks, 'TS');
    }

    if (phenomena.includes('FG')) {
      pushUnique(remarks, 'FOG');
    } else if (phenomena.includes('BR')) {
      pushUnique(remarks, 'MIST');
    }

    if (phenomena.includes('FZRA')) {
      pushUnique(remarks, 'FREEZING PRECIP');
    } else if (
      phenomena.includes('RA') ||
      phenomena.includes('SHRA') ||
      phenomena.includes('DZ')
    ) {
      pushUnique(remarks, 'PRECIP');
    }

    if (phenomena.includes('SN') || phenomena.includes('SHSN')) {
      pushUnique(remarks, 'SNOW');
    }

    if (
      tempC !== null &&
      tempC <= 2 &&
      (
        phenomena.includes('RA') ||
        phenomena.includes('SHRA') ||
        phenomena.includes('DZ') ||
        phenomena.includes('FZRA') ||
        phenomena.includes('SN') ||
        phenomena.includes('SHSN') ||
        (cloudBase !== null && cloudBase <= 2000)
      )
    ) {
      pushUnique(remarks, 'ICING RISK');
    }
  }

  inspect(data.depWx);
  inspect(data.arrWx);

  if (arrivalNeedsAlternate(data.arrWx)) {
    pushUnique(remarks, 'ALTN REQUIRED');
  }

  return remarks.length ? remarks.join(' / ') : 'NIL';
}

async function getAirportWeather(icao) {
  if (!icao) return null;

  const [officialMetar, officialTaf] = await Promise.all([
    getMetar(icao),
    getTaf(icao)
  ]);

  let metar = officialMetar;
  let taf = officialTaf;
  let metarSource = officialMetar ? icao : null;
  let tafSource = officialTaf ? icao : null;
  let metarFallback = false;
  let tafFallback = false;
  let metarDistanceNm = 0;
  let tafDistanceNm = 0;
  let mode = 'LIVE';

  const fallbackPromises = [];
  let needFallbackMetar = false;
  let needFallbackTaf = false;

  if (!metar) {
    needFallbackMetar = true;
    fallbackPromises.push(getNearestOfficial(getMetar, icao));
  }

  if (!taf) {
    needFallbackTaf = true;
    fallbackPromises.push(getNearestOfficial(getTaf, icao));
  }

  if (fallbackPromises.length) {
    const results = await Promise.all(fallbackPromises);
    let resultIndex = 0;

    if (needFallbackMetar) {
      const fallbackMetar = results[resultIndex++];
      metar = fallbackMetar.text;
      metarSource = fallbackMetar.source;
      metarFallback = fallbackMetar.fallback;
      metarDistanceNm = fallbackMetar.distanceNm;
      if (fallbackMetar.fallback) mode = 'FALLBACK';
    }

    if (needFallbackTaf) {
      const fallbackTaf = results[resultIndex++];
      taf = fallbackTaf.text;
      tafSource = fallbackTaf.source;
      tafFallback = fallbackTaf.fallback;
      tafDistanceNm = fallbackTaf.distanceNm;
      if (fallbackTaf.fallback) mode = 'FALLBACK';
    }
  }

  if (!metar) metar = 'NOT AVAILABLE';
  if (!taf) taf = 'NOT AVAILABLE';

  if (metar === 'NOT AVAILABLE' && taf === 'NOT AVAILABLE') {
    mode = 'NO DATA';
  }

  return {
    airport: icao,
    mode,
    metar,
    taf,
    metarSource,
    tafSource,
    metarFallback,
    tafFallback,
    metarDistanceNm,
    tafDistanceNm
  };
}


function formatDateOnly(d) {
  return d.toISOString().slice(0, 10);
}

function formatUtcClock(d) {
  const hh = String(d.getUTCHours()).padStart(2, '0');
  const mm = String(d.getUTCMinutes()).padStart(2, '0');
  return `${hh}:${mm} UTC`;
}

function pickNearestHourlyIndex(times) {
  if (!Array.isArray(times) || !times.length) return -1;

  const now = Date.now();
  let bestIndex = -1;
  let bestDiff = Infinity;

  for (let i = 0; i < times.length; i++) {
    const t = Date.parse(times[i]);
    if (Number.isNaN(t)) continue;

    const diff = t - now;
    if (diff >= 0 && diff < bestDiff) {
      bestDiff = diff;
      bestIndex = i;
    }
  }

  if (bestIndex !== -1) return bestIndex;
  return times.length - 1;
}

function formatWindAloft(directionDeg, speedKt) {
  if (!Number.isFinite(directionDeg) || !Number.isFinite(speedKt)) return null;

  let dir = Math.round(directionDeg / 10) * 10;
  if (dir === 360) dir = 0;

  const ddd = String(dir).padStart(3, '0');
  const ss = String(Math.round(speedKt)).padStart(2, '0');
  return `${ddd}${ss}KT`;
}

async function getWindsAloftForAirport(icao) {
  if (!icao) return null;

  const airport = await findAirportByIcao(icao);
  if (!airport || !Number.isFinite(airport.lat) || !Number.isFinite(airport.lon)) return null;

  const url = new URL('https://api.open-meteo.com/v1/gfs');
  url.searchParams.set('latitude', String(airport.lat));
  url.searchParams.set('longitude', String(airport.lon));
  url.searchParams.set(
    'hourly',
    [
      'wind_speed_925hPa',
      'wind_direction_925hPa',
      'wind_speed_850hPa',
      'wind_direction_850hPa',
      'wind_speed_700hPa',
      'wind_direction_700hPa'
    ].join(',')
  );
  url.searchParams.set('wind_speed_unit', 'kn');
  url.searchParams.set('timezone', 'UTC');
  url.searchParams.set('forecast_days', '2');

  const cacheKey = `winds:${url.toString()}`;
  const cached = getCached(cacheKey);
  if (cached !== undefined) return cached;

  try {
    const res = await fetchWithTimeout(
      url.toString(),
      { headers: { 'User-Agent': 'NatGlobeAviation/1.0' } },
      FETCH_TIMEOUT_WINDS_MS
    );

    if (!res.ok) {
      setCached(cacheKey, null, NEGATIVE_CACHE_TTL_MS);
      return null;
    }

    const json = await res.json();
    const hourly = json?.hourly;

    if (!hourly?.time?.length) {
      setCached(cacheKey, null, NEGATIVE_CACHE_TTL_MS);
      return null;
    }

    const idx = pickNearestHourlyIndex(hourly.time);
    if (idx < 0) {
      setCached(cacheKey, null, NEGATIVE_CACHE_TTL_MS);
      return null;
    }

    const formatted = {
      airport: icao,
      timeUtc: hourly.time[idx] || null,
      levels: {
        '2000FT': formatWindAloft(hourly.wind_direction_925hPa?.[idx], hourly.wind_speed_925hPa?.[idx]),
        'FL050': formatWindAloft(hourly.wind_direction_850hPa?.[idx], hourly.wind_speed_850hPa?.[idx]),
        'FL100': formatWindAloft(hourly.wind_direction_700hPa?.[idx], hourly.wind_speed_700hPa?.[idx])
      }
    };

    setCached(cacheKey, formatted, WEATHER_CACHE_TTL_MS);
    return formatted;
  } catch {
    return null;
  }
}

function hasAnyWindsLine(windsAloft) {
  if (!windsAloft) return false;

  const dep = windsAloft.dep?.levels || {};
  const arr = windsAloft.arr?.levels || {};

  return Object.values(dep).some(Boolean) || Object.values(arr).some(Boolean);
}

function buildWindsLine(label, winds) {
  if (!winds?.levels) return null;

  const parts = [];
  if (winds.levels['2000FT']) parts.push(`2000FT ${winds.levels['2000FT']}`);
  if (winds.levels['FL050']) parts.push(`FL050 ${winds.levels['FL050']}`);
  if (winds.levels['FL100']) parts.push(`FL100 ${winds.levels['FL100']}`);

  if (!parts.length) return null;
  return `${label} ${parts.join('   ')}`;
}

function buildDispatchData(query, depWx, arrWx, altnWx, windsAloft) {
  const now = new Date();

  return {
    date: formatDateOnly(now),
    timeUtc: formatUtcClock(now),
    flight: normalizeFlight(query.flight),
    route: normalizeRoute(query.route),
    remarks: normalizeRemarks(query.remarks),
    dep: normalizeIcao(query.dep),
    arr: normalizeIcao(query.arr),
    depWx,
    arrWx,
    altnWx,
    windsAloft,
    includeDepMetar: parseBoolean(query.includeDepMetar),
    includeDepTaf: parseBoolean(query.includeDepTaf),
    includeArrMetar: parseBoolean(query.includeArrMetar),
    includeArrTaf: parseBoolean(query.includeArrTaf),
    includeAltnMetar: parseBoolean(query.includeAltnMetar),
    includeAltnTaf: parseBoolean(query.includeAltnTaf),
    includeWindsAloft: parseBoolean(query.includeWindsAloft)
  };
}

function buildWeatherSectionLines(label, wx, wantMetar, wantTaf) {
  if (!wx || (!wantMetar && !wantTaf)) return [];

  const lines = [];
  lines.push(`${label} (${wx.airport}) ${getMetarFlightCategory(wx.metar)}`);

  if (wantMetar) {
    lines.push('METAR');
    lines.push(wx.metar || 'NOT AVAILABLE');
    lines.push('');
  }

  if (wantTaf) {
    lines.push('TAF');
    lines.push(wx.taf || 'NOT AVAILABLE');
    lines.push('');
  }

  return lines;
}

function buildDispatchText(data) {
  const headerLine1 = [
    'OPS NATGLOBE AVIATION',
    `DATE ${data.date}`,
    `UTC ${data.timeUtc.replace(' UTC', '')}`
  ].join('   ');

  const headerLine2 = [
    data.flight ? `FLT ${data.flight}` : null,
    data.dep ? `ORIG ${data.dep}` : null,
    data.arr ? `DEST ${data.arr}` : null,
    data.route ? `ROUTE ${data.route}` : null
  ].filter(Boolean).join('   ');

  const lines = [
    'ACARS WEATHER REPORT',
    '--------------------',
    headerLine1,
    headerLine2,
    ''
  ];

  lines.push(...buildWeatherSectionLines('DEP WX', data.depWx, data.includeDepMetar, data.includeDepTaf));
  lines.push(...buildWeatherSectionLines('ARR WX', data.arrWx, data.includeArrMetar, data.includeArrTaf));
  lines.push(...buildWeatherSectionLines('ALTN WX', data.altnWx, data.includeAltnMetar, data.includeAltnTaf));

  if (data.includeWindsAloft && hasAnyWindsLine(data.windsAloft)) {
    lines.push('WINDS ALOFT');

    const depLine = buildWindsLine('DEP', data.windsAloft?.dep);
    const arrLine = buildWindsLine('ARR', data.windsAloft?.arr);

    if (depLine) lines.push(depLine);
    if (arrLine) lines.push(arrLine);

    lines.push('');
  }

  lines.push(`RMK ${generateAutoRemark(data)}`);
  lines.push('');
  lines.push('END OF REPORT');

  return lines.join('\n');
}

function getSingleSourceStatus(text, fallback) {
  if (!text || text === 'NOT AVAILABLE') {
    return { mode: 'NO DATA', rank: 3 };
  }

  if (fallback) {
    return { mode: 'FALLBACK', rank: 2 };
  }

  return { mode: 'LIVE', rank: 1 };
}

function combineStatuses(statuses) {
  if (!statuses.length) {
    return { mode: 'NO DATA', label: 'NO DATA' };
  }

  let worst = statuses[0];
  for (const status of statuses) {
    if (status.rank > worst.rank) worst = status;
  }

  return {
    mode: worst.mode,
    label: worst.mode
  };
}

function summarizeAirportStatus(wx, icao, includeMetar, includeTaf) {
  if (!icao) {
    return {
      airport: '',
      mode: 'EMPTY',
      label: ''
    };
  }

  if (!wx) {
    return {
      airport: icao,
      mode: 'NO DATA',
      label: 'NO DATA'
    };
  }

  const statuses = [];

  if (includeMetar) {
    statuses.push(getSingleSourceStatus(wx.metar, wx.metarFallback));
  }

  if (includeTaf) {
    statuses.push(getSingleSourceStatus(wx.taf, wx.tafFallback));
  }

  if (!statuses.length) {
    if (wx.metar && wx.metar !== 'NOT AVAILABLE') {
      return {
        airport: icao,
        mode: wx.metarFallback ? 'FALLBACK' : 'LIVE',
        label: wx.metarFallback ? 'FALLBACK' : 'LIVE'
      };
    }

    return {
      airport: icao,
      mode: 'NO DATA',
      label: 'NO DATA'
    };
  }

  const combined = combineStatuses(statuses);

  return {
    airport: icao,
    mode: combined.mode,
    label: combined.label
  };
}

async function getSuggestedAlternate(arrIcao, currentAltnIcao = '') {
  const arr = normalizeIcao(arrIcao);
  const currentAltn = normalizeIcao(currentAltnIcao);

  if (!arr) return null;

  const arrWx = await getAirportWeather(arr);
  if (!arrivalNeedsAlternate(arrWx)) return null;

  const candidates = await getNearbyAirports(arr, SUGGESTED_ALTN_LIMIT);

  for (const candidate of candidates) {
    if (candidate.icao === currentAltn) continue;

    const wx = await getAirportWeather(candidate.icao);
    if (!wx || !wx.metar || wx.metar === 'NOT AVAILABLE') continue;
    if (arrivalNeedsAlternate(wx)) continue;

    return {
      airport: candidate.icao,
      distanceNm: candidate.distanceNm,
      weatherMode: wx.metarFallback ? 'FALLBACK' : 'LIVE'
    };
  }

  return null;
}function buildPerformanceOutputSection(
  kind,
  airport,
  wx,
  runwayIdent,
  runwayHeading,
  weightLbs,
  runwayCondition,
  runwayLengthFt,
  runwaySlopePct,
  runwayElevationFt,
  runwayWidthFt,
  runwaySurface
) {
  const metar = wx?.metar && wx.metar !== 'NOT AVAILABLE' ? String(wx.metar) : '';
  const wind = parseWindDetailed(metar);
  const oatC = parseTemperatureC(metar);
  const dewpointC = parseDewpointC(metar);
  const qnhHpa = parseQnhHpa(metar);
  const qnhIn = hpaToInHg(qnhHpa);
  const elevationFt = Number.isFinite(runwayElevationFt)
    ? Math.round(runwayElevationFt)
    : (Number.isFinite(airport?.elevationFt) ? Math.round(airport.elevationFt) : null);
  const densityAltitudeFt = computeDensityAltitudeFt(elevationFt, oatC, qnhHpa);
  const observation = getMetarObservationData(metar);
  const weatherSource = {
    mode: wx?.mode || 'NO DATA',
    station: wx?.metarSource || '',
    fallback: Boolean(wx?.metarFallback),
    distanceNm: Number.isFinite(wx?.metarDistanceNm) ? wx.metarDistanceNm : null,
    observedAt: observation.observedAt,
    ageMinutes: observation.ageMinutes
  };

  const components =
    wind && !wind.variable && Number.isFinite(wind.direction) && Number.isFinite(wind.speed) && Number.isFinite(runwayHeading)
      ? computeWindComponents(wind.direction, wind.speed, runwayHeading)
      : { headwindKt: null, crosswindKt: null };

  if (kind === 'takeoff') {
    return {
      runwayAndWeather: {
        apt: {
          icao: airport?.icao || '',
          name: airport?.name || ''
        },
        wind: wind
          ? {
              raw: wind.raw,
              direction: wind.direction,
              speedKt: wind.speed,
              gustKt: wind.gust,
              variable: wind.variable
            }
          : null,
        rwy: runwayIdent || '',
        hwXw: {
          headwindKt: components.headwindKt,
          crosswindKt: components.crosswindKt
        },
        toraFt: Number.isFinite(runwayLengthFt) ? runwayLengthFt : null,
        oatC,
        dewpointC,
        hdgDeg: runwayHeading,
        qnhIn,
        qnhHpa,
        elevFt: elevationFt,
        rwyCond: runwayCondition || '',
        densityAltFt: densityAltitudeFt,
        rwySlopePct: Number.isFinite(runwaySlopePct) ? runwaySlopePct : null,
        widthFt: Number.isFinite(runwayWidthFt) ? runwayWidthFt : null,
        surface: runwaySurface || '',
        weatherSource
      },
      inputs: {
        weightLbs: Number.isFinite(weightLbs) ? weightLbs : AIRCRAFT_PROFILE.maxTakeoffWeightLbs,
        flaps: AIRCRAFT_PROFILE.takeoff.defaultFlaps,
        powerSetting: AIRCRAFT_PROFILE.takeoff.powerSetting,
        ac: AIRCRAFT_PROFILE.takeoff.ac
      },
      outputs: {
        vrKias: null,
        vyKias: null,
        vxKias: null,
        accelCheckFt: null,
        rwyLimitFt: Number.isFinite(runwayLengthFt) ? runwayLengthFt : null,
        limitCode: AIRCRAFT_PROFILE.takeoff.limitCode,
        takeoffDistanceRequiredFt: null,
        distance50FtFt: null,
        rotatePitch: AIRCRAFT_PROFILE.takeoff.rotatePitch,
        xwindLimitKt: AIRCRAFT_PROFILE.takeoff.xwindLimitKt
      },
      messages: ['NONE']
    };
  }

  return {
    airportAndWeather: {
      apt: {
        icao: airport?.icao || '',
        name: airport?.name || ''
      },
      wind: wind
        ? {
            raw: wind.raw,
            direction: wind.direction,
            speedKt: wind.speed,
            gustKt: wind.gust,
            variable: wind.variable
          }
        : null,
      rwy: runwayIdent || '',
      hwXw: {
        headwindKt: components.headwindKt,
        crosswindKt: components.crosswindKt
      },
      ldaFt: Number.isFinite(runwayLengthFt) ? runwayLengthFt : null,
      oatC,
      dewpointC,
      hdgDeg: runwayHeading,
      qnhIn,
      qnhHpa,
      elevFt: elevationFt,
      rwyCond: runwayCondition || '',
      densityAltFt: densityAltitudeFt,
      rwySlopePct: Number.isFinite(runwaySlopePct) ? runwaySlopePct : null,
      widthFt: Number.isFinite(runwayWidthFt) ? runwayWidthFt : null,
      surface: runwaySurface || '',
      weatherSource
    },
    inputs: {
      landingWeightLbs: Number.isFinite(weightLbs) ? weightLbs : AIRCRAFT_PROFILE.maxLandingWeightLbs,
      flaps: AIRCRAFT_PROFILE.landing.defaultFlaps,
      approachSpeedKias: null,
      ac: AIRCRAFT_PROFILE.landing.ac
    },
    outputs: {
      vrefKias: null,
      finalApproachSpeedKias: null,
      landingDistanceRequiredFt: null,
      distance50FtFt: null,
      rwyLimitFt: Number.isFinite(runwayLengthFt) ? runwayLengthFt : null,
      limitCode: AIRCRAFT_PROFILE.landing.limitCode,
      braking: AIRCRAFT_PROFILE.landing.braking
    },
    goAround: {
      goAroundPower: AIRCRAFT_PROFILE.landing.goAroundPower,
      flapsUpSpeedKias: null
    }
  };
}

async function buildPerformanceData(query) {
  const dep = normalizeIcao(query.dep);
  const arr = normalizeIcao(query.arr);

  const takeoffRunwayIdent = normalizeRunwayEndIdent(query.takeoffRunway || query.depRunway || '');
  const landingRunwayIdent = normalizeRunwayEndIdent(query.landingRunway || query.arrRunway || '');

  const [depAirport, arrAirport, depWx, arrWx, takeoffRunwayData, landingRunwayData] = await Promise.all([
    dep ? findAirportByIcao(dep) : null,
    arr ? findAirportByIcao(arr) : null,
    dep ? getAirportWeather(dep) : null,
    arr ? getAirportWeather(arr) : null,
    dep && takeoffRunwayIdent ? findRunwayDirection(dep, takeoffRunwayIdent) : null,
    arr && landingRunwayIdent ? findRunwayDirection(arr, landingRunwayIdent) : null
  ]);

  const takeoffRunwayHeading =
    normalizeHeading(query.takeoffRunwayHeading ?? query.depRunwayHeading) ??
    takeoffRunwayData?.heading ??
    null;

  const landingRunwayHeading =
    normalizeHeading(query.landingRunwayHeading ?? query.arrRunwayHeading) ??
    landingRunwayData?.heading ??
    null;

  const takeoffWeightLbs = normalizeWeight(query.takeoffWeightLbs ?? query.weightLbs);
  const landingWeightLbs = normalizeWeight(query.landingWeightLbs ?? query.weightLbs);

  const takeoffRunwayCondition =
    String(query.takeoffRunwayCondition || '').trim().toUpperCase() ||
    takeoffRunwayData?.surface ||
    '';

  const landingRunwayCondition =
    String(query.landingRunwayCondition || '').trim().toUpperCase() ||
    landingRunwayData?.surface ||
    '';

  const takeoffRunwayLengthFt =
    normalizeWeight(query.takeoffRunwayLengthFt ?? query.toraFt) ??
    takeoffRunwayData?.toraFt ??
    null;

  const landingRunwayLengthFt =
    normalizeWeight(query.landingRunwayLengthFt ?? query.ldaFt) ??
    landingRunwayData?.ldaFt ??
    null;

  const landingRunwaySlopePct =
    normalizeDecimal(query.landingRunwaySlopePct) ??
    landingRunwayData?.slopePct ??
    null;

  const takeoffRunwaySlopePct =
    normalizeDecimal(query.takeoffRunwaySlopePct) ??
    takeoffRunwayData?.slopePct ??
    null;

  const takeoffRunwayElevationFt =
    normalizeWeight(query.takeoffRunwayElevationFt ?? query.depRunwayElevationFt) ??
    takeoffRunwayData?.elevationFt ??
    null;

  const landingRunwayElevationFt =
    normalizeWeight(query.landingRunwayElevationFt ?? query.arrRunwayElevationFt) ??
    landingRunwayData?.elevationFt ??
    null;

  const takeoffRunwayWidthFt =
    normalizeWeight(query.takeoffRunwayWidthFt) ??
    takeoffRunwayData?.widthFt ??
    null;

  const landingRunwayWidthFt =
    normalizeWeight(query.landingRunwayWidthFt) ??
    landingRunwayData?.widthFt ??
    null;

  return {
    generatedAt: new Date().toISOString(),
    profileVersion: 'NGA-PA28R-1',
    advisory: true,
    aircraft: AIRCRAFT_PROFILE,
    takeoff: buildPerformanceOutputSection(
      'takeoff',
      depAirport,
      depWx,
      takeoffRunwayIdent,
      takeoffRunwayHeading,
      takeoffWeightLbs,
      takeoffRunwayCondition,
      takeoffRunwayLengthFt,
      takeoffRunwaySlopePct,
      takeoffRunwayElevationFt,
      takeoffRunwayWidthFt,
      takeoffRunwayData?.surface || takeoffRunwayCondition
    ),
    landing: buildPerformanceOutputSection(
      'landing',
      arrAirport,
      arrWx,
      landingRunwayIdent,
      landingRunwayHeading,
      landingWeightLbs,
      landingRunwayCondition,
      landingRunwayLengthFt,
      landingRunwaySlopePct,
      landingRunwayElevationFt,
      landingRunwayWidthFt,
      landingRunwayData?.surface || landingRunwayCondition
    )
  };
}


app.get('/booking', (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'booking.html'));
});

app.get('/bookings', (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'booking.html'));
});

app.get('/NGA-PRIVATE-FLIGHT-BOOKINGS', (req, res) => {
  res.redirect('/bookings');
});

app.get('/booking-confirmation', (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'booking-confirmation.html'));
});

app.get('/manage-booking/:reference/:token', (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'manage-booking.html'));
});

app.get('/booking-start', (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'booking-login.html'));
});

app.get('/booking-portal', (req, res) => {
  res.redirect('/booking-start');
});

app.get('/booking-login', (req, res) => {
  res.redirect('/booking-start');
});

app.get('/portal', (req, res) => {
  res.redirect('/booking-start');
});

app.get('/booking-ops', (req, res) => {
  const pilotAccess = hasPilotAccess(req);
  const fileName = pilotAccess ? 'booking-ops.html' : 'pilot-login.html';
  if (pilotAccess) res.setHeader('X-NGA-Pilot-Shell', '1');
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', fileName));
});

app.get('/booking-ops/requests/:id/reimbursement-statement', requirePilotAccess, (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'reimbursement-statement.html'));
});

app.get('/booking-ops/requests/:id/operational-flight-plan', requirePilotAccess, (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'operational-flight-plan.html'));
});

function sendBoardingPassPage(req, res) {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'boarding-pass.html'));
}

app.get('/boarding-pass/:token', (req, res) => {
  sendBoardingPassPage(req, res);
});

app.get('/pass/:reference/passenger-information-pass/:token', (req, res) => {
  sendBoardingPassPage(req, res);
});

app.get('/private-flight-information-pass/:reference/:token', (req, res) => {
  sendBoardingPassPage(req, res);
});

app.get('/private-flight-agreement/:reference/:token', (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'private-flight-agreement.html'));
});

function findPublicReimbursementStatement(reference, token) {
  const request = bookingRequests.find(item => (
    item.id === String(reference || '').trim().toUpperCase()
    && item.reimbursementStatementToken === String(token || '').trim()
  ));
  if (!request || !isBoardingPassReady(request) || !request.reimbursementStatement) return null;
  return request;
}

app.get('/private-flight-reimbursement-statement/:reference/:token', async (req, res) => {
  await bookingStoreReady;
  const request = findPublicReimbursementStatement(req.params.reference, req.params.token);
  if (!request) return res.status(404).send('Reimbursement Statement not available.');
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'reimbursement-statement.html'));
});

app.get('/private-flight-time-proposal/:reference/:token/:action?', (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'time-proposal-response.html'));
});

function findTimeProposalRequest(reference, token) {
  const request = bookingRequests.find(item => (
    item.id === String(reference || '').trim().toUpperCase()
    && item.timeProposal?.token === String(token || '').trim()
  ));
  if (!request?.timeProposal) return null;
  return request;
}

app.get('/api/private-flight-time-proposals/:reference/:token', async (req, res) => {
  await bookingStoreReady;
  const request = findTimeProposalRequest(req.params.reference, req.params.token);
  if (!request) return res.status(404).json({ error: 'TIME PROPOSAL NOT AVAILABLE' });
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    proposal: {
      reference: request.id,
      route: `${boardingPassAirportLabel(request.dep, request.depName)} to ${boardingPassAirportLabel(request.arr, request.arrName)}`,
      currentDate: request.timeProposal.originalDate || request.requestDate || '',
      currentTime: request.timeProposal.originalTime || request.requestTime || '',
      proposedDate: request.timeProposal.date || '',
      proposedTime: request.timeProposal.time || '',
      proposedLabel: proposedTimeLabel(request.timeProposal),
      note: request.timeProposal.note || '',
      responseStatus: request.timeProposal.responseStatus || 'PENDING',
      responseMessage: request.timeProposal.responseMessage || '',
      respondedAt: request.timeProposal.respondedAt || ''
    }
  });
});

app.post('/api/private-flight-time-proposals/:reference/:token/respond', async (req, res) => {
  await bookingStoreReady;
  const request = findTimeProposalRequest(req.params.reference, req.params.token);
  if (!request) return res.status(404).json({ error: 'TIME PROPOSAL NOT AVAILABLE' });
  const decision = String(req.body?.decision || '').trim().toUpperCase();
  if (!['ACCEPTED', 'DENIED'].includes(decision)) return res.status(400).json({ error: 'SELECT ACCEPT OR DENY' });
  const message = normalizeBookingText(req.body?.message, 500);
  request.timeProposal.responseStatus = decision;
  request.timeProposal.responseMessage = message;
  request.timeProposal.respondedAt = new Date().toISOString();
  if (decision === 'ACCEPTED') {
    request.requestDate = request.timeProposal.date;
    request.requestTime = request.timeProposal.time;
    await addBookingTimelineEvent(request.id, 'TIME PROPOSAL ACCEPTED', message || proposedTimeLabel(request.timeProposal));
  } else {
    await addBookingTimelineEvent(request.id, 'TIME PROPOSAL DENIED', message || 'Passenger declined the proposed departure time.');
  }
  await persistBookingRequest(request);
  res.json({
    ok: true,
    reference: request.id,
    status: request.timeProposal.responseStatus,
    proposedLabel: proposedTimeLabel(request.timeProposal)
  });
});

app.get('/pass-check/:token', (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.sendFile(path.join(__dirname, 'views', 'pass-verification.html'));
});

function agreementSignatureMatches(passenger, signatureName) {
  const normalize = value => normalizeBookingText(value, 80).replace(/\s+/g, ' ').trim().toUpperCase();
  return Boolean(signatureName) && normalize(passenger.name) === normalize(signatureName);
}

function findAgreementByToken(token) {
  const request = bookingRequests.find(item => getRequestPassengers(item).some(passenger => passenger.agreementToken === token));
  if (!request || !isBoardingPassReady(request)) return { request: null, passenger: null };
  const passenger = getRequestPassengers(request).find(item => item.agreementToken === token) || null;
  return { request, passenger };
}

app.get('/api/private-flight-agreements/:token', async (req, res) => {
  await bookingStoreReady;
  const { request, passenger } = findAgreementByToken(String(req.params.token || '').trim());
  if (!request || !passenger) return res.status(404).json({ error: 'AGREEMENT NOT AVAILABLE' });
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    agreement: {
      reference: request.id,
      status: passenger.agreementSignedAt ? 'SIGNED' : 'AWAITING SIGNATURE',
      signedAt: passenger.agreementSignedAt || '',
      passenger: {
        title: passenger.title || '',
        name: passenger.name || 'Passenger',
        dob: passenger.dob || '',
        passportCountry: passenger.passportCountry || '',
        passport: maskedPassport(passenger)
      },
      flight: {
        route: `${boardingPassAirportLabel(request.dep, request.depName)} to ${boardingPassAirportLabel(request.arr, request.arrName)}`,
        date: emailDate(request.requestDate),
        boardingTime: `${boardingPassBoardingTime(request.requestTime)} Local Time`,
        departureTime: `${formatBoardingPassTime(request.requestTime)} Local Time`,
        flightTime: emailFlightTime(request),
        aircraft: PUBLIC_AIRCRAFT_TYPE,
        baggage: boardingPassBaggage(request)
      }
    }
  });
});

function publicReimbursementStatementView(request) {
  return {
    id: request.id,
    dep: request.dep,
    arr: request.arr,
    depName: request.depName,
    arrName: request.arrName,
    seats: request.seats,
    extras: request.extras,
    estimatedFlightMinutes: request.estimatedFlightMinutes,
    crew: request.crew,
    passengers: getRequestPassengers(request).map(passenger => ({
      number: passenger.number,
      name: passenger.name,
      email: passenger.email,
      phone: passenger.phone
    })),
    reimbursementStatement: request.reimbursementStatement,
    siirtoPhone: request.reimbursementStatement?.siirtoPhone || String(process.env.BOOKING_SIIRTO_PHONE || '').trim(),
    paymentUrl: bookingPaymentUrl(request)
  };
}

app.get('/api/private-flight-reimbursement-statement/:reference/:token', async (req, res) => {
  await bookingStoreReady;
  const request = findPublicReimbursementStatement(req.params.reference, req.params.token);
  if (!request) return res.status(404).json({ error: 'REIMBURSEMENT STATEMENT NOT AVAILABLE' });
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({ request: publicReimbursementStatementView(request) });
});

app.get('/api/private-flight-reimbursement-statement/:reference/:token/pdf', async (req, res) => {
  await bookingStoreReady;
  const request = findPublicReimbursementStatement(req.params.reference, req.params.token);
  if (!request) return res.status(404).json({ error: 'REIMBURSEMENT STATEMENT NOT AVAILABLE' });
  const pdf = await createReimbursementStatementPdf(request);
  res.setHeader('Content-Type', 'application/pdf');
  res.setHeader('Content-Disposition', `inline; filename="${request.id}-REIMBURSEMENT-STATEMENT.pdf"`);
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.send(pdf);
});

app.post('/api/private-flight-agreements/:token/sign', async (req, res) => {
  await bookingStoreReady;
  const { request, passenger } = findAgreementByToken(String(req.params.token || '').trim());
  if (!request || !passenger) return res.status(404).json({ error: 'AGREEMENT NOT AVAILABLE' });
  if (passenger.agreementSignedAt) return res.json({ ok: true, signedAt: passenger.agreementSignedAt, alreadySigned: true });

  const signatureName = normalizeBookingText(req.body?.signatureName, 80);
  const accepted = req.body?.accepted === true || req.body?.accepted === 'true';
  if (!accepted) return res.status(400).json({ error: 'AGREEMENT ACCEPTANCE REQUIRED' });
  if (!agreementSignatureMatches(passenger, signatureName)) {
    return res.status(400).json({ error: 'TYPE YOUR FULL NAME EXACTLY AS SHOWN IN THE AGREEMENT' });
  }

  passenger.agreementAccepted = true;
  passenger.agreementSignatureName = signatureName;
  passenger.agreementSignedAt = new Date().toISOString();
  passenger.agreementVersion = 'PRIVATE-FLIGHT-AGREEMENT-2026-06-24';
  await persistBookingRequest(request);
  await addBookingTimelineEvent(request.id, 'PASSENGER AGREEMENT SIGNED', `${passenger.name || `PAX ${passenger.number || 1}`} / PAX ${passenger.number || 1}`);
  res.json({ ok: true, signedAt: passenger.agreementSignedAt });
});

app.post('/api/pilot-login', (req, res) => {
  const code = String(req.body?.code || '').trim();
  const profile = pilotAccessProfiles().find(item => item.code === code);
  if (!profile) {
    return res.status(401).json({ error: 'INVALID PILOT CODE' });
  }
  if (!profile.active) {
    return res.status(403).json({ error: 'PILOT PROFILE IS INACTIVE' });
  }

  res.setHeader('Set-Cookie', pilotCookieOptions(profile));
  res.json({
    ok: true,
    role: profile.role,
    name: profile.name,
    capabilities: pilotCapabilities(profile),
    expiresInSeconds: PILOT_SESSION_MAX_AGE_SECONDS
  });
});

app.get('/api/pilot-session', requirePilotAccess, (req, res) => {
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    session: req.pilotSession,
    capabilities: pilotCapabilities(req.pilotProfile),
    expiresAt: new Date(req.pilotSession.exp * 1000).toISOString()
  });
});

app.get('/api/pilot-passkeys', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const passkeys = passkeysForProfile(req.pilotSession).map(passkeyPublicView);
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({ passkeys });
});

app.post('/api/pilot-passkeys/registration/options', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  try {
    const profile = {
      role: passkeyProfileKey(req.pilotSession),
      name: normalizeBookingText(req.pilotSession.name, 60).toUpperCase()
    };
    const { rpID, expectedOrigin } = webAuthnConfiguration();
    const options = await generateRegistrationOptions({
      rpName: WEBAUTHN_RP_NAME,
      rpID,
      userID: new Uint8Array(Buffer.from(`nga-private-aviation/${profile.role}`, 'utf8')),
      userName: `nga-${profile.role.toLowerCase()}`,
      userDisplayName: `${profile.name} / ${profile.role}`,
      timeout: 60000,
      attestationType: 'none',
      excludeCredentials: passkeysForProfile(profile).map(passkey => ({
        id: passkey.credentialId,
        transports: passkey.transports || []
      })),
      authenticatorSelection: {
        residentKey: 'required',
        userVerification: 'required'
      },
      preferredAuthenticatorType: 'localDevice'
    });
    const transactionId = rememberPasskeyChallenge(passkeyRegistrationChallenges, {
      challenge: options.challenge,
      profile,
      rpID,
      expectedOrigin
    });
    res.json({ options, transactionId });
  } catch (err) {
    console.error('PASSKEY REGISTRATION OPTIONS:', err.message);
    res.status(500).json({ error: 'UNABLE TO START DEVICE PASSKEY SETUP' });
  }
});

app.post('/api/pilot-passkeys/registration/verify', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const challenge = consumePasskeyChallenge(passkeyRegistrationChallenges, req.body?.transactionId);
  if (!challenge) return res.status(400).json({ error: 'PASSKEY SETUP EXPIRED. TRY AGAIN.' });
  if (passkeyProfileKey(req.pilotSession) !== challenge.profile.role) {
    return res.status(403).json({ error: 'PILOT SESSION DOES NOT MATCH PASSKEY SETUP' });
  }
  try {
    const verification = await verifyRegistrationResponse({
      response: req.body?.credential,
      expectedChallenge: challenge.challenge,
      expectedOrigin: challenge.expectedOrigin,
      expectedRPID: challenge.rpID,
      requireUserVerification: true
    });
    if (!verification.verified || !verification.registrationInfo) {
      return res.status(400).json({ error: 'DEVICE PASSKEY COULD NOT BE VERIFIED' });
    }
    const credential = verification.registrationInfo.credential;
    const passkey = {
      id: `PK-${randomUUID().slice(0, 12).toUpperCase()}`,
      profileRole: challenge.profile.role,
      profileName: challenge.profile.name,
      credentialId: credential.id,
      publicKey: Buffer.from(credential.publicKey).toString('base64url'),
      counter: Number(credential.counter || 0),
      transports: Array.isArray(credential.transports) ? credential.transports : [],
      createdAt: new Date().toISOString(),
      lastUsedAt: null
    };
    await persistPilotPasskey(passkey);
    res.json({ ok: true, passkey: passkeyPublicView(passkey) });
  } catch (err) {
    console.error('PASSKEY REGISTRATION VERIFY:', err.message);
    res.status(400).json({ error: 'DEVICE PASSKEY SETUP FAILED' });
  }
});

app.post('/api/pilot-passkeys/authentication/options', async (req, res) => {
  await bookingStoreReady;
  if (!pilotPasskeys.size) {
    return res.status(409).json({ error: 'NO DEVICE PASSKEY IS SET UP. USE THE PILOT ACCESS CODE FIRST.' });
  }
  try {
    const { rpID, expectedOrigin } = webAuthnConfiguration();
    const options = await generateAuthenticationOptions({
      rpID,
      timeout: 60000,
      userVerification: 'required'
    });
    const transactionId = rememberPasskeyChallenge(passkeyAuthenticationChallenges, {
      challenge: options.challenge,
      rpID,
      expectedOrigin
    });
    res.json({ options, transactionId });
  } catch (err) {
    console.error('PASSKEY AUTHENTICATION OPTIONS:', err.message);
    res.status(500).json({ error: 'UNABLE TO START DEVICE PASSKEY LOGIN' });
  }
});

app.post('/api/pilot-passkeys/authentication/verify', async (req, res) => {
  await bookingStoreReady;
  const challenge = consumePasskeyChallenge(passkeyAuthenticationChallenges, req.body?.transactionId);
  if (!challenge) return res.status(400).json({ error: 'PASSKEY LOGIN EXPIRED. TRY AGAIN.' });
  const credentialId = String(req.body?.credential?.id || '').trim();
  const storedPasskey = pilotPasskeys.get(credentialId);
  if (!storedPasskey) return res.status(401).json({ error: 'THIS DEVICE PASSKEY IS NOT REGISTERED' });
  const profile = pilotAccessProfiles().find(item => item.role === storedPasskey.profileRole);
  if (!profile?.active) return res.status(403).json({ error: 'THE PILOT ROLE FOR THIS PASSKEY IS NO LONGER ACTIVE' });
  try {
    const verification = await verifyAuthenticationResponse({
      response: req.body?.credential,
      expectedChallenge: challenge.challenge,
      expectedOrigin: challenge.expectedOrigin,
      expectedRPID: challenge.rpID,
      credential: {
        id: storedPasskey.credentialId,
        publicKey: Buffer.from(storedPasskey.publicKey, 'base64url'),
        counter: Number(storedPasskey.counter || 0),
        transports: storedPasskey.transports || []
      },
      requireUserVerification: true
    });
    if (!verification.verified) return res.status(401).json({ error: 'DEVICE PASSKEY COULD NOT BE VERIFIED' });
    storedPasskey.counter = Number(verification.authenticationInfo.newCounter || 0);
    storedPasskey.lastUsedAt = new Date().toISOString();
    storedPasskey.profileName = profile.name;
    await persistPilotPasskey(storedPasskey);
    res.setHeader('Set-Cookie', pilotCookieOptions(profile));
    res.json({ ok: true, role: profile.role, name: profile.name });
  } catch (err) {
    console.error('PASSKEY AUTHENTICATION VERIFY:', err.message);
    res.status(401).json({ error: 'DEVICE PASSKEY LOGIN FAILED' });
  }
});

app.delete('/api/pilot-passkeys/:id', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const passkey = [...pilotPasskeys.values()].find(item => item.id === req.params.id);
  if (!passkey || passkey.profileRole !== passkeyProfileKey(req.pilotSession)) {
    return res.status(404).json({ error: 'DEVICE PASSKEY NOT FOUND' });
  }
  await removePilotPasskey(passkey.credentialId);
  res.json({ ok: true });
});

app.post('/api/pilot-logout', (req, res) => {
  res.setHeader('Set-Cookie', `${PILOT_COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0`);
  res.json({ ok: true });
});

app.get('/api/booking-airports', async (req, res) => {
  try {
    const airports = await getBookingAirportCatalog();
    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.json({ airports });
  } catch (err) {
    console.error(err);
    res.status(500).json({ airports: bookingAirports });
  }
});

app.get('/api/cost-share-flights', async (req, res) => {
  await bookingStoreReady;
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    flights: costShareFlights.map(publicFlightView),
    requests: bookingRequests.slice(-8).reverse()
  });
});

app.get('/api/booking-availability', async (req, res) => {
  await bookingStoreReady;
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    dates: [...bookingAvailability.entries()].map(([date, item]) => ({ date, ...item }))
  });
});

function bookingAccessByEmail(referenceInput, emailInput) {
  const reference = normalizeBookingText(referenceInput, 40).toUpperCase();
  const email = normalizeBookingEmail(emailInput);
  if (!reference || !email || !email.includes('@')) return { error: 'REFERENCE AND PASSENGER EMAIL REQUIRED', status: 400 };
  const request = bookingRequests.find(item => item.id === reference || item.flightId === reference);
  if (!request) return { error: 'BOOKING REQUEST NOT FOUND', status: 404 };
  const passengers = getRequestPassengers(request);
  const matchingPassenger = passengers.find(passenger => normalizeBookingEmail(passenger.email) === email) || null;
  const extraEmails = normalizeAdditionalEmailContacts(request.additionalEmailContacts).map(item => normalizeBookingEmail(item));
  const payerEmail = normalizeBookingEmail(request.reimbursementStatement?.payerEmail);
  const requestEmail = normalizeBookingEmail(request.email);
  const allowed = Boolean(matchingPassenger || requestEmail === email || extraEmails.includes(email) || (payerEmail && payerEmail === email));
  if (!allowed) return { error: 'BOOKING REQUEST NOT FOUND FOR THIS EMAIL', status: 404 };
  return { reference, email, request, passengers, matchingPassenger, requestEmail };
}

function managementAccessByToken(referenceInput, tokenInput) {
  const reference = normalizeBookingText(referenceInput, 40).toUpperCase();
  const token = normalizeBookingText(tokenInput, 80);
  const request = bookingRequests.find(item => item.id === reference || item.flightId === reference);
  if (!request || !token) return null;
  const passengers = getRequestPassengers(request);
  const passenger = passengers.find(item => item.managementToken === token) || null;
  return passenger ? { request, passengers, passenger } : null;
}

const MANAGE_BAG_LIMITS = {
  'CARRY-ON SUITCASE': 15,
  'SOFT DUFFLE BAG': 20,
  'WEEKEND HOLDALL': 15,
  'SMALL BACKPACK': 8,
  'GARMENT BAG': 10,
  'OTHER BAG - PILOT REVIEW': 20
};
const MANAGE_SEATS = new Set(['REAR LEFT WINDOW', 'REAR RIGHT WINDOW', 'NO PREFERENCE']);
const MANAGE_EXTRAS = ['WINE', 'CHAMPAGNE', 'BEER', 'SOFT DRINKS / WATER', 'SNACKS', 'AIRPORT TRANSFERS'];

function selectedManageExtras(request) {
  const source = String(request.extras || '').toUpperCase();
  return MANAGE_EXTRAS.filter(item => source.includes(item));
}

function bookingManagementView(request, passenger) {
  const isLeadPassenger = Number(passenger.number || 1) === 1 || normalizeBookingEmail(passenger.email) === normalizeBookingEmail(request.email);
  const pendingStage = ['REQUESTED', 'NEEDS INFO', 'WAITLIST'].includes(String(request.status || '').toUpperCase()) && request.pilotDecision !== 'APPROVED';
  const managementRequest = request.managementRequest || null;
  const isClosed = ['DECLINED', 'CANCELLED'].includes(String(request.status || '').toUpperCase());
  return {
    reference: request.id,
    statusLabel: request.status || 'REQUESTED',
    pilotDecision: request.pilotDecision || 'PENDING',
    paymentStatus: request.paymentStatus || 'UNPAID',
    route: `${boardingPassAirportLabel(request.dep, request.depName)} to ${boardingPassAirportLabel(request.arr, request.arrName)}`,
    date: emailDate(request.requestDate),
    departureTime: `${formatBoardingPassTime(request.requestTime)} Local Time`,
    passengerName: passenger.name || 'Passenger',
    phone: passenger.phone || '',
    carryOnBags: request.carryOnBags === 'YES' ? 'YES' : 'NO',
    bagType: request.bagType || 'CARRY-ON SUITCASE',
    baggageWeightKg: request.carryOnBags === 'YES' ? String(request.baggageWeightKg || '') : '',
    powerBanks: request.powerBanks === 'YES' ? 'YES' : 'NO',
    seatPreference: MANAGE_SEATS.has(request.seatPreference) ? request.seatPreference : 'NO PREFERENCE',
    extras: selectedManageExtras(request),
    extrasNotes: request.extrasNotes || '',
    canDirectEdit: Boolean(isLeadPassenger && pendingStage),
    isClosed,
    managementRequest: managementRequest ? {
      type: managementRequest.type,
      status: managementRequest.status,
      submittedAt: managementRequest.submittedAt,
      resolvedAt: managementRequest.resolvedAt || ''
    } : null
  };
}

function normalizeManagementPatch(body) {
  const phone = normalizeBookingText(body?.phone, 40);
  const carryOnBags = body?.carryOnBags === 'YES' ? 'YES' : 'NO';
  const bagType = Object.hasOwn(MANAGE_BAG_LIMITS, body?.bagType) ? body.bagType : 'CARRY-ON SUITCASE';
  const baggageWeight = Number(String(body?.baggageWeightKg || '').replace(',', '.'));
  if (carryOnBags === 'YES' && (!Number.isFinite(baggageWeight) || baggageWeight <= 0 || baggageWeight > MANAGE_BAG_LIMITS[bagType])) {
    return { error: `BAGGAGE WEIGHT MUST BE BETWEEN 1 AND ${MANAGE_BAG_LIMITS[bagType]} KG FOR THIS BAG TYPE` };
  }
  const seatPreference = MANAGE_SEATS.has(body?.seatPreference) ? body.seatPreference : 'NO PREFERENCE';
  const extrasInput = Array.isArray(body?.extras) ? body.extras : [];
  const extras = MANAGE_EXTRAS.filter(item => extrasInput.includes(item));
  return {
    patch: {
      phone,
      carryOnBags,
      bagType: carryOnBags === 'YES' ? bagType : '',
      baggageWeightKg: carryOnBags === 'YES' ? String(baggageWeight) : '',
      powerBanks: body?.powerBanks === 'YES' ? 'YES' : 'NO',
      seatPreference,
      extras,
      extrasNotes: normalizeBookingText(body?.extrasNotes, 260)
    }
  };
}

function applyManagementPatch(request, passenger, patch) {
  passenger.phone = patch.phone || passenger.phone || '';
  if (Number(passenger.number || 1) === 1) request.phone = passenger.phone;
  request.carryOnBags = patch.carryOnBags;
  request.bagType = patch.bagType;
  request.baggageWeightKg = patch.baggageWeightKg;
  request.powerBanks = patch.powerBanks;
  request.seatPreference = patch.seatPreference;
  request.extras = patch.extras.join(' / ');
  request.extrasNotes = patch.extrasNotes;
  request.lastPassengerUpdateAt = new Date().toISOString();
}

function managementPatchSummary(patch) {
  return [
    `PHONE ${patch.phone || 'UNCHANGED'}`,
    `BAGGAGE ${patch.carryOnBags === 'YES' ? `${patch.bagType} / ${patch.baggageWeightKg}KG` : 'NONE'}`,
    `POWER BANK ${patch.powerBanks}`,
    `SEAT ${patch.seatPreference}`,
    `EXTRAS ${patch.extras.length ? patch.extras.join(', ') : 'NONE'}`,
    patch.extrasNotes ? `NOTES ${patch.extrasNotes}` : ''
  ].filter(Boolean).join(' / ');
}

async function notifyPilotOfBookingManagement(request, label, detail) {
  const recipient = String(process.env.PILOT_NOTIFICATION_EMAIL || '').trim();
  if (!recipient) return false;
  return sendBookingEmail({
    to: recipient,
    subject: `${label} ${request.id}`,
    text: [
      `Reference: ${request.id}`,
      `Route: ${request.depName || request.dep} to ${request.arrName || request.arr}`,
      `Departure: ${request.requestDate} ${request.requestTime}`,
      detail,
      '',
      'Open Booking Operations to review the flight file.'
    ].join('\n')
  });
}

app.post('/api/booking-status', async (req, res) => {
  await bookingStoreReady;
  const access = bookingAccessByEmail(req.body?.reference, req.body?.email);
  if (access.error) return res.status(access.status).json({ error: access.error });
  const { request, passengers, matchingPassenger, requestEmail } = access;

  const signedCount = passengers.filter(passenger => passenger.agreementSignedAt).length;
  const agreementStatus = passengers.length
    ? `${signedCount}/${passengers.length} signed`
    : 'Pending';
  const matchedPassPassenger = matchingPassenger || passengers.find(passenger => normalizeBookingEmail(passenger.email) === requestEmail) || passengers[0];
  const flightPassUrl = isBoardingPassReady(request) && matchedPassPassenger?.boardingPassToken
    ? `${PUBLIC_SITE_URL}/private-flight-information-pass/${encodeURIComponent(request.id)}/${matchedPassPassenger.boardingPassToken}`
    : '';

  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    request: {
      reference: request.id,
      statusLabel: request.status || 'REQUESTED',
      route: `${boardingPassAirportLabel(request.dep, request.depName)} to ${boardingPassAirportLabel(request.arr, request.arrName)}`,
      date: emailDate(request.requestDate),
      departureTime: `${formatBoardingPassTime(request.requestTime)} Local Time`,
      pilotDecision: request.pilotDecision || 'PENDING',
      paymentStatus: request.paymentStatus || 'UNPAID',
      agreementStatus,
      passengerCount: passengers.length,
      flightTime: emailFlightTime(request),
      flightPassUrl,
      canManage: Boolean(matchingPassenger),
      managementRequestStatus: request.managementRequest?.status || ''
    }
  });
});

app.post('/api/booking-manage-link', async (req, res) => {
  await bookingStoreReady;
  const access = bookingAccessByEmail(req.body?.reference, req.body?.email);
  if (access.error) return res.status(access.status).json({ error: access.error });
  const { request, matchingPassenger } = access;
  if (!matchingPassenger) return res.status(403).json({ error: 'MANAGE BOOKING ACCESS IS AVAILABLE TO NAMED PASSENGERS ONLY' });
  const throttleKey = `${request.id}:${normalizeBookingEmail(matchingPassenger.email)}`;
  const lastSentAt = bookingManageLinkThrottle.get(throttleKey) || 0;
  if (Date.now() - lastSentAt < 60000) return res.status(429).json({ error: 'A MANAGE BOOKING LINK WAS JUST SENT. PLEASE CHECK YOUR EMAIL.' });
  bookingManageLinkThrottle.set(throttleKey, Date.now());
  if (!matchingPassenger.managementToken) matchingPassenger.managementToken = createBookingManagementToken();
  await persistBookingRequest(request);
  const url = `${PUBLIC_SITE_URL}/manage-booking/${encodeURIComponent(request.id)}/${matchingPassenger.managementToken}`;
  const html = privateFlightEmailHtml({
    status: 'MANAGE BOOKING',
    reference: request.id,
    greeting: emailPassengerName(matchingPassenger),
    intro: 'Use the private link below to review and manage the permitted parts of your flight request.',
    details: [
      ['Route', `${boardingPassAirportLabel(request.dep, request.depName)} to ${boardingPassAirportLabel(request.arr, request.arrName)}`],
      ['Date', emailDate(request.requestDate)],
      ['Departure', `${formatBoardingPassTime(request.requestTime)} Local Time`],
      ['Status', request.status || 'REQUESTED']
    ],
    sections: [{
      title: 'SECURE BOOKING ACCESS',
      html: `<p style="margin:8px 0 14px;line-height:1.6;color:#031c45">This link is personal to you. Do not forward it.</p><a href="${url}" style="display:inline-block;padding:12px 16px;background:#031c45;color:#ffffff;text-decoration:none;font-weight:700">OPEN MANAGE BOOKING</a>`
    }],
    closing: ['Best regards,', 'NGA Private Aviation Team', 'info.ngaprivateaviation@gmail.com']
  });
  try {
    const sent = await sendBookingEmail({
      to: matchingPassenger.email,
      subject: `Manage booking ${request.id}`,
      text: `Open your secure booking management page:\n${url}\n\nDo not forward this personal link.`,
      html
    });
    if (!sent) return res.status(503).json({ error: 'BOOKING EMAIL SERVICE IS NOT CONFIGURED' });
  } catch (error) {
    console.error('MANAGE BOOKING LINK:', error.message);
    return res.status(502).json({ error: 'UNABLE TO SEND MANAGE BOOKING LINK' });
  }
  await addBookingTimelineEvent(request.id, 'MANAGE LINK SENT', `Secure manage link sent to passenger ${matchingPassenger.number || 1}.`);
  res.json({ message: 'SECURE MANAGE BOOKING LINK SENT BY EMAIL' });
});

app.get('/api/manage-booking/:reference/:token', async (req, res) => {
  await bookingStoreReady;
  const access = managementAccessByToken(req.params.reference, req.params.token);
  if (!access) return res.status(404).json({ error: 'MANAGE BOOKING LINK IS NOT VALID' });
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({ booking: bookingManagementView(access.request, access.passenger) });
});

app.patch('/api/manage-booking/:reference/:token', async (req, res) => {
  await bookingStoreReady;
  const access = managementAccessByToken(req.params.reference, req.params.token);
  if (!access) return res.status(404).json({ error: 'MANAGE BOOKING LINK IS NOT VALID' });
  const { request, passenger } = access;
  const action = String(req.body?.action || 'UPDATE').trim().toUpperCase();
  const note = normalizeBookingText(req.body?.note, 300);
  const currentView = bookingManagementView(request, passenger);
  if (currentView.isClosed) return res.status(409).json({ error: 'THIS BOOKING IS CLOSED' });
  if (request.managementRequest?.status === 'PENDING') return res.status(409).json({ error: 'A PASSENGER REQUEST IS ALREADY AWAITING OPERATIONS REVIEW' });

  if (action === 'REQUEST_CANCELLATION') {
    request.managementRequest = {
      id: `MNG-${randomUUID().slice(0, 8).toUpperCase()}`,
      type: 'CANCELLATION',
      status: 'PENDING',
      passengerNumber: passenger.number || 1,
      passengerName: passenger.name || 'Passenger',
      submittedBy: passenger.email || '',
      note: note || 'Passenger requested cancellation review.',
      submittedAt: new Date().toISOString()
    };
    await persistBookingRequest(request);
    await addBookingTimelineEvent(request.id, 'CANCELLATION REQUESTED', `Passenger ${passenger.number || 1}: ${request.managementRequest.note}`);
    void notifyPilotOfBookingManagement(request, 'Cancellation request', request.managementRequest.note).catch(error => console.error('MANAGEMENT EMAIL:', error.message));
    return res.json({ message: 'CANCELLATION REQUEST SENT TO OPERATIONS', booking: bookingManagementView(request, passenger) });
  }

  const normalized = normalizeManagementPatch(req.body);
  if (normalized.error) return res.status(400).json({ error: normalized.error });
  if (currentView.canDirectEdit) {
    applyManagementPatch(request, passenger, normalized.patch);
    await persistBookingRequest(request);
    await addBookingTimelineEvent(request.id, 'PASSENGER UPDATE', `Passenger ${passenger.number || 1} updated permitted booking details. ${managementPatchSummary(normalized.patch)}`);
    void notifyPilotOfBookingManagement(request, 'Passenger booking updated', managementPatchSummary(normalized.patch)).catch(error => console.error('MANAGEMENT EMAIL:', error.message));
    return res.json({ message: 'BOOKING DETAILS UPDATED', booking: bookingManagementView(request, passenger) });
  }

  request.managementRequest = {
    id: `MNG-${randomUUID().slice(0, 8).toUpperCase()}`,
    type: 'CHANGE',
    status: 'PENDING',
    passengerNumber: passenger.number || 1,
    passengerName: passenger.name || 'Passenger',
    submittedBy: passenger.email || '',
    requested: normalized.patch,
    note,
    submittedAt: new Date().toISOString()
  };
  await persistBookingRequest(request);
  await addBookingTimelineEvent(request.id, 'CHANGE REQUESTED', `Passenger ${passenger.number || 1}: ${managementPatchSummary(normalized.patch)}${note ? ` / ${note}` : ''}`);
  void notifyPilotOfBookingManagement(request, 'Passenger change request', `${managementPatchSummary(normalized.patch)}${note ? ` / ${note}` : ''}`).catch(error => console.error('MANAGEMENT EMAIL:', error.message));
  res.json({ message: 'CHANGE REQUEST SENT TO OPERATIONS', booking: bookingManagementView(request, passenger) });
});

app.get('/api/booking-ops/availability', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  res.json({ dates: [...bookingAvailability.entries()].map(([date, item]) => ({ date, ...item })) });
});

app.put('/api/booking-ops/availability/:date', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  if (!requireOperationsControl(req, res)) return;
  const date = String(req.params.date || '').trim();
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return res.status(400).json({ error: 'VALID DATE REQUIRED' });
  const isOpen = req.body?.isOpen === true || req.body?.isOpen === 'true';
  const item = {
    isOpen,
    note: normalizeBookingText(req.body?.note, 120),
    updatedAt: new Date().toISOString()
  };
  bookingAvailability.set(date, item);
  await persistAvailability(date, item);
  res.json({ date, ...item });
});

app.get('/api/booking-ops/aircraft-status', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({ aircraftStatus: aircraftOperationalStatus });
});

app.patch('/api/booking-ops/aircraft-status', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  if (!requireFlightCrew(req, res)) return;
  const actor = pilotActor(req);
  aircraftOperationalStatus = normalizeAircraftOperationalStatus({
    ...aircraftOperationalStatus,
    ...req.body,
    updatedAt: new Date().toISOString(),
    updatedBy: actor,
    fuelLog: aircraftOperationalStatus.fuelLog
  }, aircraftOperationalStatus);
  await persistAircraftOperationalStatus();
  res.json({ aircraftStatus: aircraftOperationalStatus });
});

app.post('/api/booking-ops/aircraft-status/fuel-log', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  if (!requireFlightCrew(req, res)) return;
  const phase = normalizeBookingText(req.body?.phase, 30).toUpperCase();
  const allowedPhases = new Set(['PRE-FLIGHT', 'TAXI', 'IN-FLIGHT', 'POST-FLIGHT', 'REFUEL', 'OIL CHECK']);
  if (!allowedPhases.has(phase)) return res.status(400).json({ error: 'SELECT A VALID FUEL OR OIL CHECKPOINT' });
  const fuelGal = optionalOperationalNumber(req.body?.fuelGal, null, 0, AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.fuel.usableGallons);
  const oilQuarts = optionalOperationalNumber(req.body?.oilQuarts, null, 0, 20);
  if (fuelGal === null && oilQuarts === null) return res.status(400).json({ error: 'ENTER A FUEL OR OIL READING' });
  const actor = pilotActor(req);
  const flightId = normalizeBookingText(req.body?.flightId, 50).toUpperCase();
  const entry = {
    id: randomUUID(),
    flightId,
    phase,
    fuelGal,
    oilQuarts,
    note: normalizeBookingText(req.body?.note, 240),
    recordedAt: new Date().toISOString(),
    recordedBy: actor
  };
  aircraftOperationalStatus = normalizeAircraftOperationalStatus({
    ...aircraftOperationalStatus,
    fuelOnBoardGal: fuelGal ?? aircraftOperationalStatus.fuelOnBoardGal,
    oilQuarts: oilQuarts ?? aircraftOperationalStatus.oilQuarts,
    updatedAt: entry.recordedAt,
    updatedBy: actor,
    fuelLog: [...aircraftOperationalStatus.fuelLog, entry]
  }, aircraftOperationalStatus);
  await persistAircraftOperationalStatus();
  const request = flightId ? bookingRequests.find(item => item.id === flightId) : null;
  if (request) {
    await addBookingTimelineEvent(
      request.id,
      'AIRCRAFT FLUID CHECK',
      `${phase}${fuelGal === null ? '' : ` / FUEL ${fuelGal} USG`}${oilQuarts === null ? '' : ` / OIL ${oilQuarts} QT`}`,
      actor
    );
  }
  res.status(201).json({ aircraftStatus: aircraftOperationalStatus, entry });
});

app.get('/api/booking-ops/storage-health', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  let persistedRequests = null;
  let persistedCrewLogbookEntries = null;
  let liveWarning = bookingStoreStatus.warning;
  if (bookingPool) {
    try {
      const result = await bookingPool.query('SELECT COUNT(*)::int AS count FROM booking_requests');
      persistedRequests = Number(result.rows[0]?.count || 0);
      const logbookResult = await bookingPool.query('SELECT COUNT(*)::int AS count FROM crew_logbook_entries');
      persistedCrewLogbookEntries = Number(logbookResult.rows[0]?.count || 0);
    } catch (err) {
      liveWarning = [liveWarning, `booking count: ${err.message}`].filter(Boolean).join(' / ').slice(0, 500);
    }
  }
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    mode: bookingStoreStatus.mode,
    loadedRequests: bookingRequests.length,
    persistedRequests,
    loadedCrewLogbookEntries: crewLogbookEntries.length,
    persistedCrewLogbookEntries,
    warning: liveWarning
  });
});

app.get('/api/booking-ops/logbook', requirePilotAccess, requireCrewLogbookAccess, async (req, res) => {
  await bookingStoreReady;
  const owner = crewLogbookOwner(req);
  const queryStatus = normalizeBookingText(req.query.status, 20).toUpperCase();
  const queryRole = normalizeBookingText(req.query.role, 30).toUpperCase();
  const from = normalizeBookingText(req.query.from, 10);
  const to = normalizeBookingText(req.query.to, 10);
  if (queryStatus && queryStatus !== 'ALL' && !CREW_LOGBOOK_STATUSES.includes(queryStatus)) {
    return res.status(400).json({ error: 'INVALID LOGBOOK STATUS FILTER' });
  }
  if (queryRole && queryRole !== 'ALL' && !CREW_LOGBOOK_ROLES.includes(queryRole)) {
    return res.status(400).json({ error: 'INVALID LOGBOOK ROLE FILTER' });
  }
  if ((from && !validCrewLogbookDate(from)) || (to && !validCrewLogbookDate(to))) {
    return res.status(400).json({ error: 'LOGBOOK DATE FILTERS MUST USE VALID YYYY-MM-DD DATES' });
  }
  if (from && to && from > to) return res.status(400).json({ error: 'LOGBOOK FROM DATE MUST NOT BE AFTER TO DATE' });
  const ownedEntries = crewLogbookEntries.filter(entry => entry.crewKey === owner.key);
  const filteredEntries = filterCrewLogbookEntries(ownedEntries, req.query);
  const requestedLimit = Number(req.query.limit);
  const requestedOffset = Number(req.query.offset);
  const limit = Number.isFinite(requestedLimit) ? Math.max(1, Math.min(500, Math.floor(requestedLimit))) : 100;
  const offset = Number.isFinite(requestedOffset) ? Math.max(0, Math.floor(requestedOffset)) : 0;
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    version: CREW_LOGBOOK_VERSION,
    owner: { role: owner.role, name: owner.name },
    entries: filteredEntries.slice(offset, offset + limit).map(crewLogbookPublicView),
    total: filteredEntries.length,
    limit,
    offset,
    stats: crewLogbookStats(ownedEntries),
    filteredStats: crewLogbookStats(filteredEntries),
    storageMode: bookingStoreStatus.mode
  });
});

app.get('/api/booking-ops/logbook/stats', requirePilotAccess, requireCrewLogbookAccess, async (req, res) => {
  await bookingStoreReady;
  const owner = crewLogbookOwner(req);
  const ownedEntries = crewLogbookEntries.filter(entry => entry.crewKey === owner.key);
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    version: CREW_LOGBOOK_VERSION,
    owner: { role: owner.role, name: owner.name },
    stats: crewLogbookStats(ownedEntries),
    storageMode: bookingStoreStatus.mode
  });
});

app.get('/api/booking-ops/logbook/prefill/:flightId', requirePilotAccess, requireCrewLogbookAccess, async (req, res) => {
  await bookingStoreReady;
  const request = crewLogbookFlightRequest(req.params.flightId);
  if (!request) return res.status(404).json({ error: 'FLIGHT RECORD NOT FOUND' });
  const owner = crewLogbookOwner(req);
  const existing = crewLogbookEntries.find(entry => entry.crewKey === owner.key && entry.flightId === request.id);
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    prefill: crewLogbookPrefill(request, req),
    existingEntry: existing ? crewLogbookPublicView(existing) : null
  });
});

app.get('/api/booking-ops/logbook/entries/:id', requirePilotAccess, requireCrewLogbookAccess, async (req, res) => {
  await bookingStoreReady;
  const entry = crewLogbookEntryForRequest(req, req.params.id);
  if (!entry) return res.status(404).json({ error: 'LOGBOOK ENTRY NOT FOUND' });
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({ entry: crewLogbookPublicView(entry) });
});

app.post('/api/booking-ops/logbook/entries', requirePilotAccess, requireCrewLogbookAccess, async (req, res) => {
  await bookingStoreReady;
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  const owner = crewLogbookOwner(req);
  const linkedReference = normalizeBookingText(body.flightId, 80).toUpperCase();
  let linkedRequest = null;
  let prefill = {};
  let prefillWarnings = [];
  if (linkedReference) {
    linkedRequest = crewLogbookFlightRequest(linkedReference);
    if (!linkedRequest) return res.status(404).json({ error: 'FLIGHT RECORD NOT FOUND' });
    const duplicate = crewLogbookEntries.find(entry => entry.crewKey === owner.key && entry.flightId === linkedRequest.id);
    if (duplicate) {
      return res.status(409).json({
        error: duplicate.status === 'VOID'
          ? 'A VOIDED ENTRY ALREADY EXISTS FOR THIS FLIGHT; RESTORE IT INSTEAD OF CREATING A DUPLICATE'
          : 'A LOGBOOK ENTRY ALREADY EXISTS FOR THIS FLIGHT',
        entry: crewLogbookPublicView(duplicate)
      });
    }
    const flightPrefill = crewLogbookPrefill(linkedRequest, req);
    prefillWarnings = flightPrefill.warnings;
    const { warnings, linkedFlight, ...flightFields } = flightPrefill;
    prefill = { ...flightFields, linkedFlight, prefillWarnings };
  }
  const base = newCrewLogbookEntry(req, prefill);
  const normalized = applyCrewLogbookFields(base, body);
  if (normalized.errors.length) return res.status(400).json({ error: normalized.errors.join(' / '), errors: normalized.errors });
  const entry = normalized.entry;
  if (linkedRequest) {
    entry.flightId = linkedRequest.id;
    entry.flightReference = normalizeBookingText(linkedRequest.operationalFlightPlan?.flightReference || linkedRequest.id, 40).toUpperCase();
    entry.source = prefill.source;
  }
  entry.status = 'DRAFT';
  entry.createdAt = base.createdAt;
  entry.createdBy = base.createdBy;
  entry.updatedAt = base.updatedAt;
  entry.updatedBy = base.updatedBy;
  crewLogbookAudit(entry, 'CREATED', pilotActor(req), linkedRequest ? `DRAFT PREFILLED FROM ${linkedRequest.id}` : 'MANUAL DRAFT CREATED');
  crewLogbookEntries.push(entry);
  await persistCrewLogbookEntry(entry);
  res.status(201).json({ entry: crewLogbookPublicView(entry), warnings: prefillWarnings });
});

app.patch('/api/booking-ops/logbook/entries/:id', requirePilotAccess, requireCrewLogbookAccess, async (req, res) => {
  await bookingStoreReady;
  const entry = crewLogbookEntryForRequest(req, req.params.id);
  if (!entry) return res.status(404).json({ error: 'LOGBOOK ENTRY NOT FOUND' });
  if (entry.status === 'VOID') return res.status(409).json({ error: 'RESTORE THE VOIDED ENTRY BEFORE EDITING IT' });
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  const normalized = applyCrewLogbookFields(entry, body);
  if (normalized.errors.length) return res.status(400).json({ error: normalized.errors.join(' / '), errors: normalized.errors });
  if (!normalized.changedFields.length) return res.json({ entry: crewLogbookPublicView(entry), changedFields: [] });
  Object.assign(entry, normalized.entry);
  const actor = pilotActor(req);
  if (entry.status === 'CONFIRMED') {
    entry.status = 'DRAFT';
    entry.confirmationInvalidatedAt = new Date().toISOString();
    entry.confirmationInvalidatedBy = actor;
    entry.confirmedAt = '';
    entry.confirmedBy = '';
    crewLogbookAudit(entry, 'CONFIRMATION INVALIDATED', actor, 'ENTRY CHANGED; PILOT RECONFIRMATION REQUIRED');
  }
  entry.updatedAt = new Date().toISOString();
  entry.updatedBy = actor;
  crewLogbookAudit(entry, 'UPDATED', actor, normalized.changedFields.join(', '));
  await persistCrewLogbookEntry(entry);
  res.json({ entry: crewLogbookPublicView(entry), changedFields: normalized.changedFields });
});

app.post('/api/booking-ops/logbook/entries/:id/confirm', requirePilotAccess, requireCrewLogbookAccess, async (req, res) => {
  await bookingStoreReady;
  const entry = crewLogbookEntryForRequest(req, req.params.id);
  if (!entry) return res.status(404).json({ error: 'LOGBOOK ENTRY NOT FOUND' });
  if (entry.status === 'VOID') return res.status(409).json({ error: 'VOIDED LOGBOOK ENTRIES CANNOT BE CONFIRMED' });
  const attested = req.body?.attested === true || req.body?.attested === 'true';
  if (!attested) return res.status(400).json({ error: 'PILOT ATTESTATION IS REQUIRED TO CONFIRM THIS ENTRY' });
  const errors = crewLogbookConfirmationErrors(entry);
  if (errors.length) return res.status(400).json({ error: errors.join(' / '), errors, entry: crewLogbookPublicView(entry) });
  const actor = pilotActor(req);
  const now = new Date().toISOString();
  entry.status = 'CONFIRMED';
  entry.confirmedAt = now;
  entry.confirmedBy = actor;
  entry.updatedAt = now;
  entry.updatedBy = actor;
  crewLogbookAudit(entry, 'CONFIRMED', actor, 'PILOT ATTESTED THE ENTRY IS COMPLETE AND ACCURATE');
  await persistCrewLogbookEntry(entry);
  res.json({ entry: crewLogbookPublicView(entry) });
});

async function voidCrewLogbookEntry(req, res) {
  await bookingStoreReady;
  const entry = crewLogbookEntryForRequest(req, req.params.id);
  if (!entry) return res.status(404).json({ error: 'LOGBOOK ENTRY NOT FOUND' });
  const reason = normalizeBookingText(req.body?.reason, 300);
  if (reason.length < 3) return res.status(400).json({ error: 'ENTER A REASON FOR VOIDING OR ARCHIVING THIS ENTRY' });
  if (entry.status === 'VOID') return res.json({ entry: crewLogbookPublicView(entry) });
  const actor = pilotActor(req);
  const now = new Date().toISOString();
  entry.previousStatus = entry.status;
  entry.status = 'VOID';
  entry.voidedAt = now;
  entry.voidedBy = actor;
  entry.voidReason = reason;
  entry.updatedAt = now;
  entry.updatedBy = actor;
  crewLogbookAudit(entry, 'VOIDED', actor, reason);
  await persistCrewLogbookEntry(entry);
  return res.json({ entry: crewLogbookPublicView(entry) });
}

app.post('/api/booking-ops/logbook/entries/:id/void', requirePilotAccess, requireCrewLogbookAccess, voidCrewLogbookEntry);
app.post('/api/booking-ops/logbook/entries/:id/archive', requirePilotAccess, requireCrewLogbookAccess, voidCrewLogbookEntry);

app.post('/api/booking-ops/logbook/entries/:id/restore', requirePilotAccess, requireCrewLogbookAccess, async (req, res) => {
  await bookingStoreReady;
  const entry = crewLogbookEntryForRequest(req, req.params.id);
  if (!entry) return res.status(404).json({ error: 'LOGBOOK ENTRY NOT FOUND' });
  if (entry.status !== 'VOID') return res.status(409).json({ error: 'ONLY A VOIDED ENTRY CAN BE RESTORED' });
  const actor = pilotActor(req);
  const now = new Date().toISOString();
  entry.status = 'DRAFT';
  entry.restoredAt = now;
  entry.restoredBy = actor;
  entry.updatedAt = now;
  entry.updatedBy = actor;
  entry.confirmedAt = '';
  entry.confirmedBy = '';
  crewLogbookAudit(entry, 'RESTORED AS DRAFT', actor, 'PILOT RECONFIRMATION REQUIRED');
  await persistCrewLogbookEntry(entry);
  res.json({ entry: crewLogbookPublicView(entry) });
});

app.get('/api/booking-ops/requests', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    requests: bookingRequests.slice().reverse().map(request => ({
      ...request,
      bookingMessage: formatBookingMessage(request),
      releasePanel: operationalReleasePanelState(request)
    })),
    aircraftStatus: aircraftOperationalStatus
  });
});

mountFlightManagement(app, {requirePilotAccess, requireFlightCrew, ready:bookingStoreReady, pool:()=>bookingPool,
  lookup:id=>bookingRequests.find(row=>row.id===id), raw:express.raw({type:['application/pdf','image/jpeg','image/png'],limit:'2mb'})});

mountAviationImports(app,{auth:requirePilotAccess,crew:requireFlightCrew,ready:bookingStoreReady,pool:()=>bookingPool,
  records:()=>bookingRequests,createFile:createManualFlightFile,defaults:operationalFlightPlanDefaults,normalize:normalizeOperationalFlightPlan,
  airports:getBookingAirportCatalog,schedule:operationalImportSchedule,raw:express.raw({type:'application/octet-stream',limit:'8mb'})});

app.post('/api/booking-ops/manual-flight', requirePilotAccess, async (req, res) => {
  let reservedRequest = null;
  try {
    await bookingStoreReady;
    if (!requireFlightCrew(req, res)) return;
    const input = req.body;
    if (!input || typeof input !== 'object' || Array.isArray(input)) {
      return res.status(400).json({ error:'FLIGHT DETAILS MUST BE PROVIDED AS JSON' });
    }
    const dep = String(input.dep || '').trim().toUpperCase();
    const arr = String(input.arr || '').trim().toUpperCase();
    const requestDate = String(input.requestDate || '').trim();
    const requestTime = String(input.requestTime || '').trim();
    const flightRules = String(input.flightRules || '').trim().toUpperCase();
    const estimatedFlightMinutes = input.estimatedFlightMinutes === '' || input.estimatedFlightMinutes === null || input.estimatedFlightMinutes === undefined
      ? 0
      : Number(input.estimatedFlightMinutes);
    const textFieldsValid = ['title', 'route', 'notes'].every(key => (
      input[key] === undefined || input[key] === null || typeof input[key] === 'string'
    ));
    if (!/^[A-Z]{4}$/.test(dep) || !/^[A-Z]{4}$/.test(arr)) {
      return res.status(400).json({ error:'USE EXACTLY FOUR LETTERS FOR DEPARTURE AND DESTINATION ICAO CODES' });
    }
    if (!validCrewLogbookDate(requestDate)) {
      return res.status(400).json({ error:'DEPARTURE DATE MUST BE A VALID YYYY-MM-DD DATE' });
    }
    if (!/^([01]\d|2[0-3]):[0-5]\d$/.test(requestTime)) {
      return res.status(400).json({ error:'DEPARTURE TIME MUST BE A VALID 24-HOUR LOCAL TIME' });
    }
    if (!['VFR', 'IFR'].includes(flightRules)) {
      return res.status(400).json({ error:'FLIGHT RULES MUST BE VFR OR IFR' });
    }
    if (!Number.isFinite(estimatedFlightMinutes) || estimatedFlightMinutes < 0 || estimatedFlightMinutes > 1440 || !Number.isInteger(estimatedFlightMinutes)) {
      return res.status(400).json({ error:'PLANNED EET MUST BE A WHOLE NUMBER FROM 0 TO 1440 MINUTES' });
    }
    if (!textFieldsValid) {
      return res.status(400).json({ error:'TITLE, ROUTE, AND NOTES MUST BE TEXT' });
    }
    const request = createManualFlightFile(req, { ...input, dep, arr, requestDate, requestTime, flightRules, estimatedFlightMinutes });
    const defaults = operationalFlightPlanDefaults(request);
    defaults.flightRules = request.flightRules;
    defaults.routeMode = request.flightRules;
    defaults.cruiseFlightLevel = request.flightRules === 'IFR' ? '' : 'VFR';
    if (request.route && request.route !== 'MANUAL OFP') {
      defaults.route = request.route;
      defaults.routeLegs = request.route.split(/\s+/).filter(Boolean).slice(0, 80).map(ident => ({
        type:ident === request.dep || ident === request.arr
          ? 'AIRPORT'
          : ident === 'DCT'
            ? 'DCT'
            : request.flightRules === 'IFR' ? 'IFR WAYPOINT' : 'VFR POINT',
        ident,
        name:'',
        source:'PILOT FLIGHT CREATOR'
      }));
    }
    request.operationalFlightPlan = normalizeOperationalFlightPlan(defaults, request);
    bookingRequests.push(request);
    reservedRequest = request;
    await persistBookingRequest(request);
    reservedRequest = null;
    addBookingTimelineEvent(
      request.id,
      'PILOT FLIGHT CREATED',
      `${request.dep}-${request.arr} / ${request.requestDate} ${request.requestTime} / ${request.flightRules}`,
      pilotActor(req)
    ).catch(error => console.error('MANUAL FLIGHT TIMELINE:', error.message));
    return res.status(201).json({
      request: {
        ...request,
        bookingMessage: formatBookingMessage(request)
      }
    });
  } catch (error) {
    if (reservedRequest) {
      const reservedIndex = bookingRequests.indexOf(reservedRequest);
      if (reservedIndex !== -1) bookingRequests.splice(reservedIndex, 1);
    }
    console.error('MANUAL FLIGHT CREATE:', error.message);
    return res.status(500).json({ error:'UNABLE TO CREATE PILOT FLIGHT' });
  }
});

function reimbursementPdfText(value, limit = 70) {
  const text = String(value || '---').replace(/\s+/g, ' ').trim() || '---';
  return text.length > limit ? `${text.slice(0, Math.max(0, limit - 3))}...` : text;
}

function reimbursementPdfNumber(value) {
  const number = Number(String(value || 0).replace(',', '.').replace(/[^0-9.-]/g, ''));
  return Number.isFinite(number) ? number : 0;
}

function reimbursementPdfMoney(value) {
  return `EUR ${reimbursementPdfNumber(value).toFixed(2)}`;
}

function ofpRound(value, digits = 1) {
  const number = Number(value);
  if (!Number.isFinite(number)) return 0;
  const factor = 10 ** digits;
  return Math.round(number * factor) / factor;
}

function ofpClock(value, minutes = 0) {
  const match = String(value || '').match(/^(\d{1,2}):(\d{2})/);
  if (!match) return '----';
  const total = ((Number(match[1]) * 60) + Number(match[2]) + minutes + 1440) % 1440;
  return `${String(Math.floor(total / 60)).padStart(2, '0')}${String(total % 60).padStart(2, '0')}`;
}

function ofpTimeZoneParts(instant, timeZone, includeName = false) {
  const options = {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23'
  };
  if (includeName) options.timeZoneName = 'short';
  const parts = new Intl.DateTimeFormat('en-GB', options).formatToParts(instant);
  return Object.fromEntries(parts.map(part => [part.type, part.value]));
}

function ofpLocalFlightCandidates(dateValue, timeValue, requestedTimeZone) {
  const dateMatch = String(dateValue || '').match(/^(\d{4})-(\d{2})-(\d{2})$/);
  const timeMatch = String(timeValue || '').match(/^(\d{1,2}):(\d{2})$/);
  if (!dateMatch || !timeMatch) return null;
  const hour = Number(timeMatch[1]);
  const minute = Number(timeMatch[2]);
  if (hour > 23 || minute > 59) return null;
  let timeZone = String(requestedTimeZone || 'UTC');
  try {
    new Intl.DateTimeFormat('en-GB', { timeZone }).format(new Date());
  } catch {
    timeZone = 'UTC';
  }
  const localEpoch = Date.UTC(
    Number(dateMatch[1]),
    Number(dateMatch[2]) - 1,
    Number(dateMatch[3]),
    hour,
    minute
  );
  const offsets = new Set([-36, 0, 36].map(hoursFromTarget => {
    const instant = new Date(localEpoch + (hoursFromTarget * 60 * 60 * 1000));
    const parts = ofpTimeZoneParts(instant, timeZone);
    const representedEpoch = Date.UTC(
      Number(parts.year),
      Number(parts.month) - 1,
      Number(parts.day),
      Number(parts.hour),
      Number(parts.minute),
      Number(parts.second)
    );
    return representedEpoch - instant.getTime();
  }));
  const candidates = [...offsets]
    .map(offset => new Date(localEpoch - offset))
    .filter(instant => {
      const verified = ofpTimeZoneParts(instant, timeZone);
      return `${verified.year}-${verified.month}-${verified.day}` === `${dateMatch[1]}-${dateMatch[2]}-${dateMatch[3]}`
        && verified.hour === String(hour).padStart(2, '0')
        && verified.minute === String(minute).padStart(2, '0');
    })
    .filter((instant, index, values) => values.findIndex(value => value.getTime() === instant.getTime()) === index)
    .sort((left, right) => left.getTime() - right.getTime());
  return { candidates, timeZone };
}

function ofpLocalFlightInstant(dateValue, timeValue, requestedTimeZone, occurrence = '') {
  const resolved = ofpLocalFlightCandidates(dateValue, timeValue, requestedTimeZone);
  if (!resolved?.candidates.length) return null;
  const ambiguous = resolved.candidates.length > 1;
  const normalizedOccurrence = ['EARLIER', 'LATER'].includes(String(occurrence || '').toUpperCase())
    ? String(occurrence).toUpperCase()
    : '';
  if (ambiguous && !normalizedOccurrence) {
    return { ...resolved, instant:null, ambiguous:true, occurrence:'' };
  }
  return {
    ...resolved,
    instant:normalizedOccurrence === 'LATER' ? resolved.candidates.at(-1) : resolved.candidates[0],
    ambiguous,
    occurrence:ambiguous ? normalizedOccurrence : ''
  };
}

function ofpDualClock(baseInstant, offsetMinutes, timeZone) {
  const instant = new Date(baseInstant.getTime() + (Number(offsetMinutes || 0) * 60 * 1000));
  const local = ofpTimeZoneParts(instant, timeZone, true);
  const utcDate = instant.toISOString();
  const utc = utcDate.slice(11, 16);
  const localClock = `${local.hour}:${local.minute}`;
  return {
    instant:instant.toISOString(),
    local:localClock,
    utc,
    localDate:`${local.year}-${local.month}-${local.day}`,
    utcDate:utcDate.slice(0, 10),
    zoneName:local.timeZoneName || timeZone,
    value:`${utc.replace(':', '')}Z/${localClock.replace(':', '')}L`
  };
}

function ofpSmartSchedule(dateValue, timeValue, timeZone, enrouteMinutes = 0, occurrence = '') {
  const resolved = ofpLocalFlightInstant(dateValue, timeValue, timeZone, occurrence);
  if (!resolved?.instant) return null;
  const eet = Math.max(0, Math.round(Number(enrouteMinutes) || 0));
  return {
    out:ofpDualClock(resolved.instant, 0, resolved.timeZone),
    off:ofpDualClock(resolved.instant, 10, resolved.timeZone),
    on:ofpDualClock(resolved.instant, 10 + eet, resolved.timeZone),
    in:ofpDualClock(resolved.instant, 15 + eet, resolved.timeZone),
    timeZone:resolved.timeZone,
    occurrence:resolved.occurrence
  };
}

// Import timestamps remain UTC in provenance. Adapt them once to the legacy OFP
// editor's local date/time fields (dateUtc is historically named but local).
function operationalImportSchedule(utc, departure) {
  const instant = new Date(utc);
  const timeZone = bookingAirportTimeZone(departure);
  const local = ofpTimeZoneParts(instant, timeZone);
  const dateUtc = `${local.year}-${local.month}-${local.day}`;
  const scheduledOutLocal = `${local.hour}:${local.minute}`;
  const candidates = ofpLocalFlightCandidates(dateUtc, scheduledOutLocal, timeZone)?.candidates || [];
  const minute = Math.floor(instant.getTime() / 60000);
  const index = candidates.findIndex(value => Math.floor(value.getTime() / 60000) === minute);
  if (index < 0) throw Object.assign(new Error('Imported UTC departure could not be resolved to the airport time zone.'), {status:422});
  return {dateUtc, scheduledOutLocal, scheduledOutUtc:instant.toISOString().slice(11,16), departureTimeZone:timeZone,
    departureTimeOccurrence:candidates.length > 1 ? (index === 0 ? 'EARLIER' : 'LATER') : ''};
}

function operationalFlightPlanDefaults(request) {
  const manualFlight = request?.manualFlight === true;
  const depAirport = bookingAirports.find(item => item.icao === request?.dep);
  const arrAirport = bookingAirports.find(item => item.icao === request?.arr);
  const requestedMinutes = Number(request?.estimatedFlightMinutes) || 0;
  const minutes = manualFlight
    ? Math.max(0, requestedMinutes)
    : Math.max(10, requestedMinutes || estimateBoardingPassFlightMinutes(request?.dep, request?.arr) || 60);
  const distance = depAirport && arrAirport && depAirport.icao !== arrAirport.icao
    ? ofpRound(kmToNm(haversineKm(depAirport, arrAirport)), 0)
    : manualFlight ? 0 : ofpRound((minutes / 60) * AIRCRAFT_PROFILE.cruiseTasKt, 0);
  const fuelFlowGph = 10;
  const tripFuelGal = manualFlight ? 0 : ofpRound((minutes / 60) * fuelFlowGph, 1);
  const taxiFuelGal = manualFlight ? 0 : ofpRound(AIRCRAFT_PROFILE.startTaxiTakeoffFuelGal, 1);
  const contingencyFuelGal = manualFlight ? 0 : ofpRound(Math.max(0.5, tripFuelGal * 0.05), 1);
  const finalReserveFuelGal = manualFlight ? 0 : ofpRound(fuelFlowGph * 0.5, 1);
  const departureTimeZone = bookingAirportTimeZone(depAirport || request?.dep);
  const scheduledOutLocal = /^\d{1,2}:\d{2}$/.test(String(request?.requestTime || ''))
    ? String(request.requestTime).padStart(5, '0')
    : '';
  const defaultTimeCandidates = ofpLocalFlightCandidates(request?.requestDate, scheduledOutLocal, departureTimeZone);
  const smartSchedule = ofpSmartSchedule(request?.requestDate, scheduledOutLocal, departureTimeZone, minutes, '');
  const commander = request?.crew?.commander && request.crew.commander !== 'UNASSIGNED'
    ? request.crew.commander
    : '';
  return {
    dateUtc: request?.requestDate || '',
    operatorIcao: 'ZZZ',
    flightReference: String(request?.id || 'INTERNAL-FLIGHT').toUpperCase(),
    flightNumber: '',
    aircraftRegistration: 'OH-PMK',
    aircraftModel: 'PA28-200R',
    aircraftCode: 'PA28',
    loadMode: manualFlight ? 'MANUAL' : 'BOOKING',
    commanderName: commander,
    commanderPhone: '',
    callsign: 'NGA PRIVATE AVIATION',
    departure: request?.dep || '',
    destination: request?.arr || '',
    depRunway: '',
    arrRunway: '',
    routeMode: 'VFR',
    departureProcedure: '',
    arrivalProcedure: '',
    approachProcedure: '',
    routeDataSource: 'PILOT / CURRENT AIP',
    routeLegs: request?.dep && request?.arr
      ? [
          { type: 'AIRPORT', ident: request.dep, name: '', source: 'BOOKING PRELOAD' },
          { type: 'DCT', ident: 'DCT', name: '', source: 'BOOKING PRELOAD' },
          { type: 'AIRPORT', ident: request.arr, name: '', source: 'BOOKING PRELOAD' }
        ]
      : [],
    route: request?.dep && request?.arr ? `${request.dep} DCT ${request.arr}` : '',
    clearance: '',
    alternate: '',
    alternateRoute: '',
    flightRules: 'VFR',
    cruiseFlightLevel: 'VFR',
    cruiseSpeedKt: AIRCRAFT_PROFILE.cruiseTasKt,
    distanceNm: distance,
    estimatedEnrouteMinutes: minutes,
    departureTimeZone,
    departureTimeOccurrence: '',
    departureTimeAmbiguous: Boolean(defaultTimeCandidates?.candidates.length > 1),
    scheduledOutLocal,
    scheduledOutUtc: smartSchedule?.out.utc || '',
    scheduledOut: smartSchedule?.out.value || '',
    scheduledOff: smartSchedule?.off.value || '',
    scheduledOn: smartSchedule?.on.value || '',
    scheduledIn: smartSchedule?.in.value || '',
    estimatedOut: smartSchedule?.out.value || '',
    estimatedOff: smartSchedule?.off.value || '',
    estimatedOn: smartSchedule?.on.value || '',
    estimatedIn: smartSchedule?.in.value || '',
    actualOut: '',
    actualOff: '',
    actualOn: '',
    actualIn: '',
    actualOutIso: '',
    actualOffIso: '',
    actualOnIso: '',
    actualInIso: '',
    fuelFlowGph,
    taxiFuelGal,
    tripFuelGal,
    contingencyFuelGal,
    alternateFuelGal: 0,
    finalReserveFuelGal,
    extraFuelGal: 0,
    alternateDistanceNm: 0,
    alternateEetMinutes: 0,
    bemLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.basicEmptyWeightLbs,
    bemArmIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.basicEmptyCgIn,
    crew1Lb: 0,
    crew2Lb: 0,
    passengerWeightOverrideLb: null,
    baggageWeightOverrideLb: null,
    crewArmIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.cockpit.armIn,
    passengerArmIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.rearSeats.armIn,
    fuelArmIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.fuel.armIn,
    baggageArmIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.baggage.armIn,
    baggageLimitLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.baggage.weightLimitLbs,
    fuelCapacityLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.fuel.weightLimitLbs,
    fuelCapacityGal: AIRCRAFT_WEIGHT_BALANCE_PROFILE.stations.fuel.usableGallons,
    gearRetractionMomentChangeInLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.gearRetractionMomentChangeInLb,
    maxZeroFuelWeightLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxZeroFuelWeightLbs,
    maxRampWeightLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxRampWeightLbs,
    maxTakeoffWeightLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxTakeoffWeightLbs,
    maxLandingWeightLb: AIRCRAFT_WEIGHT_BALANCE_PROFILE.maxLandingWeightLbs,
    cgForwardLimitIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.forwardCgLimits.at(-1).cgIn,
    cgAftLimitIn: AIRCRAFT_WEIGHT_BALANCE_PROFILE.aftCgLimits.at(-1).cgIn,
    weightBalanceProfile: AIRCRAFT_WEIGHT_BALANCE_PROFILE,
    performanceSnapshot: null,
    notamReviewAccepted: false,
    airspaceReviewAccepted: false,
    briefingRemarks: '',
    briefingReviewedAt: '',
    stabTrim: '',
    releaseName: commander,
    releaseAccepted: false,
    releaseSnapshot: null
  };
}

function operationalCgLimitAtWeight(points, weightLbs) {
  const weight = Number(weightLbs);
  if (!Number.isFinite(weight) || !points.length) return 0;
  if (weight <= points[0].weightLbs) return points[0].cgIn;
  const last = points.at(-1);
  if (weight >= last.weightLbs) return last.cgIn;
  for (let index = 1; index < points.length; index += 1) {
    const upper = points[index];
    const lower = points[index - 1];
    if (weight <= upper.weightLbs) {
      const ratio = (weight - lower.weightLbs) / (upper.weightLbs - lower.weightLbs);
      return lower.cgIn + ((upper.cgIn - lower.cgIn) * ratio);
    }
  }
  return last.cgIn;
}

function operationalCgEnvelopeStatus(weightLbs, cgIn) {
  const profile = AIRCRAFT_WEIGHT_BALANCE_PROFILE;
  const minimumWeight = profile.forwardCgLimits[0].weightLbs;
  const maximumWeight = profile.forwardCgLimits.at(-1).weightLbs;
  const forwardLimitIn = operationalCgLimitAtWeight(profile.forwardCgLimits, weightLbs);
  const aftLimitIn = operationalCgLimitAtWeight(profile.aftCgLimits, weightLbs);
  const weightInRange = weightLbs >= minimumWeight && weightLbs <= maximumWeight;
  return {
    forwardLimitIn: ofpRound(forwardLimitIn, 2),
    aftLimitIn: ofpRound(aftLimitIn, 2),
    withinEnvelope: weightInRange && cgIn >= forwardLimitIn && cgIn <= aftLimitIn
  };
}

function operationalFlightPlanCalculations(plan, request) {
  const profile = AIRCRAFT_WEIGHT_BALANCE_PROFILE;
  const bookingPassengerWeightLb = ofpRound(getRequestPassengers(request).reduce((sum, passenger) => sum + (Number(passenger.weightKg) || 0), 0) * 2.20462, 1);
  const bookingBaggageWeightLb = request?.carryOnBags === 'YES' ? ofpRound((Number(request.baggageWeightKg) || 0) * 2.20462, 1) : 0;
  const manualLoad = request?.manualFlight === true || String(plan.loadMode || '').toUpperCase() === 'MANUAL';
  const hasPassengerOverride = manualLoad && plan.passengerWeightOverrideLb !== null && plan.passengerWeightOverrideLb !== undefined && Number.isFinite(Number(plan.passengerWeightOverrideLb));
  const hasBaggageOverride = manualLoad && plan.baggageWeightOverrideLb !== null && plan.baggageWeightOverrideLb !== undefined && Number.isFinite(Number(plan.baggageWeightOverrideLb));
  const passengerWeightLb = hasPassengerOverride ? ofpRound(Number(plan.passengerWeightOverrideLb), 1) : bookingPassengerWeightLb;
  const baggageWeightLb = hasBaggageOverride ? ofpRound(Number(plan.baggageWeightOverrideLb), 1) : bookingBaggageWeightLb;
  const blockFuelGal = ofpRound(
    Number(plan.taxiFuelGal || 0)
      + Number(plan.tripFuelGal || 0)
      + Number(plan.contingencyFuelGal || 0)
      + Number(plan.alternateFuelGal || 0)
      + Number(plan.finalReserveFuelGal || 0)
      + Number(plan.extraFuelGal || 0),
    1
  );
  const fuelWeightLb = ofpRound(blockFuelGal * profile.fuelWeightPerGallonLbs, 1);
  const crewWeightLb = ofpRound(Number(plan.crew1Lb || 0) + Number(plan.crew2Lb || 0), 1);
  const zeroFuelWeightLb = ofpRound(profile.basicEmptyWeightLbs + crewWeightLb + passengerWeightLb + baggageWeightLb, 1);
  const rampWeightLb = ofpRound(zeroFuelWeightLb + fuelWeightLb, 1);
  const taxiBurnLb = ofpRound(Number(plan.taxiFuelGal || 0) * profile.fuelWeightPerGallonLbs, 1);
  const tripBurnLb = ofpRound(Number(plan.tripFuelGal || 0) * profile.fuelWeightPerGallonLbs, 1);
  const takeoffWeightLb = ofpRound(Math.max(0, rampWeightLb - taxiBurnLb), 1);
  const landingWeightLb = ofpRound(Math.max(0, takeoffWeightLb - tripBurnLb), 1);
  const bemMoment = profile.basicEmptyWeightLbs * profile.basicEmptyCgIn;
  const crewMoment = crewWeightLb * profile.stations.cockpit.armIn;
  const passengerMoment = passengerWeightLb * profile.stations.rearSeats.armIn;
  const baggageMoment = baggageWeightLb * profile.stations.baggage.armIn;
  const zeroFuelMoment = bemMoment + crewMoment + passengerMoment + baggageMoment;
  const takeoffFuelWeight = Math.max(0, fuelWeightLb - taxiBurnLb);
  const landingFuelWeight = Math.max(0, takeoffFuelWeight - tripBurnLb);
  const takeoffMoment = zeroFuelMoment + (takeoffFuelWeight * profile.stations.fuel.armIn);
  const takeoffGearUpMoment = takeoffMoment + profile.gearRetractionMomentChangeInLb;
  const landingMoment = zeroFuelMoment + (landingFuelWeight * profile.stations.fuel.armIn);
  const zeroFuelCgIn = zeroFuelWeightLb > 0 ? ofpRound(zeroFuelMoment / zeroFuelWeightLb, 2) : 0;
  const takeoffCgIn = takeoffWeightLb > 0 ? ofpRound(takeoffMoment / takeoffWeightLb, 2) : 0;
  const takeoffGearUpCgIn = takeoffWeightLb > 0 ? ofpRound(takeoffGearUpMoment / takeoffWeightLb, 2) : 0;
  const landingCgIn = landingWeightLb > 0 ? ofpRound(landingMoment / landingWeightLb, 2) : 0;
  const takeoffEnvelope = operationalCgEnvelopeStatus(takeoffWeightLb, takeoffCgIn);
  const gearUpEnvelope = operationalCgEnvelopeStatus(takeoffWeightLb, takeoffGearUpCgIn);
  const landingEnvelope = operationalCgEnvelopeStatus(landingWeightLb, landingCgIn);
  const zeroFuelEnvelope = operationalCgEnvelopeStatus(zeroFuelWeightLb, zeroFuelCgIn);
  const warnings = [];
  if (!String(plan.flightReference || '').trim()) warnings.push('INTERNAL FLIGHT REFERENCE REQUIRED');
  if (!/^\d{4}-\d{2}-\d{2}$/.test(String(plan.dateUtc || ''))) warnings.push('DEPARTURE DATE REQUIRED');
  if (plan.departureTimeAmbiguous && !['EARLIER', 'LATER'].includes(plan.departureTimeOccurrence)) {
    warnings.push('SELECT FIRST OR SECOND UTC OCCURRENCE FOR THE REPEATED LOCAL HOUR');
  } else if (!/^\d{2}:\d{2}$/.test(String(plan.scheduledOutLocal || '')) || !/^\d{2}:\d{2}$/.test(String(plan.scheduledOutUtc || ''))) {
    warnings.push('VALID LOCAL AND UTC DEPARTURE TIME REQUIRED');
  }
  if (!(Number(plan.estimatedEnrouteMinutes) > 0)) warnings.push('PLANNED EET REQUIRED');
  if (!crewWeightLb) warnings.push('ENTER CREW WEIGHTS');
  if (baggageWeightLb > profile.stations.baggage.weightLimitLbs) warnings.push('BAGGAGE EXCEEDS 200 LB STATION LIMIT');
  if (fuelWeightLb > profile.stations.fuel.weightLimitLbs) warnings.push('FUEL EXCEEDS 288 LB / 48 USG LIMIT');
  if (zeroFuelWeightLb > profile.maxZeroFuelWeightLbs) warnings.push('ZERO FUEL WEIGHT EXCEEDS 2650 LB LIMIT');
  if (rampWeightLb > profile.maxRampWeightLbs) warnings.push('RAMP WEIGHT EXCEEDS 2657 LB LIMIT');
  if (takeoffWeightLb > profile.maxTakeoffWeightLbs) warnings.push('TAKEOFF WEIGHT EXCEEDS 2650 LB LIMIT');
  if (landingWeightLb > profile.maxLandingWeightLbs) warnings.push('LANDING WEIGHT EXCEEDS 2650 LB LIMIT');
  if (!zeroFuelEnvelope.withinEnvelope) warnings.push('ZERO FUEL POINT OUTSIDE APPROVED CG ENVELOPE');
  if (!takeoffEnvelope.withinEnvelope) warnings.push('TAKEOFF POINT OUTSIDE APPROVED CG ENVELOPE');
  if (!gearUpEnvelope.withinEnvelope) warnings.push('GEAR-UP POINT OUTSIDE APPROVED CG ENVELOPE');
  if (!landingEnvelope.withinEnvelope) warnings.push('LANDING POINT OUTSIDE APPROVED CG ENVELOPE');
  if (!String(plan.route || '').trim()) warnings.push('ENTER PILOT ROUTE');
  if (!/^[A-Z0-9]{4}$/.test(String(plan.departure || '')) || !/^[A-Z0-9]{4}$/.test(String(plan.destination || ''))) warnings.push('VALID DEPARTURE AND DESTINATION ICAO REQUIRED');
  if (!String(plan.alternate || '').trim()) warnings.push('ALTERNATE REVIEW OPEN');
  if (!plan.notamReviewAccepted) warnings.push('NOTAM REVIEW ACKNOWLEDGEMENT REQUIRED');
  if (!plan.airspaceReviewAccepted) warnings.push('AIRSPACE REVIEW ACKNOWLEDGEMENT REQUIRED');
  if (!plan.performanceSnapshot?.departure?.runway || !plan.performanceSnapshot?.arrival?.runway) warnings.push('CAPTURE RUNWAY AND WEATHER PERFORMANCE INPUTS');
  return {
    bookingPassengerWeightLb,
    bookingBaggageWeightLb,
    loadMode: manualLoad ? 'MANUAL' : 'BOOKING',
    passengerWeightLb,
    baggageWeightLb,
    passengerWeightSource: manualLoad
      ? (hasPassengerOverride ? 'PILOT ACTUAL LOAD' : 'PILOT ENTRY REQUIRED')
      : 'BOOKING MANIFEST',
    baggageWeightSource: manualLoad
      ? (hasBaggageOverride ? 'PILOT ACTUAL LOAD' : 'PILOT ENTRY REQUIRED')
      : 'BOOKING MANIFEST',
    blockFuelGal,
    fuelWeightLb,
    crewWeightLb,
    zeroFuelWeightLb,
    rampWeightLb,
    takeoffWeightLb,
    landingWeightLb,
    zeroFuelCgIn,
    takeoffCgIn,
    takeoffGearUpCgIn,
    landingCgIn,
    forwardCgLimitIn: takeoffEnvelope.forwardLimitIn,
    aftCgLimitIn: takeoffEnvelope.aftLimitIn,
    weightBalanceProfile: profile,
    warnings,
    calculationStatus: warnings.length ? 'REVIEW REQUIRED' : 'CALCULATED / VERIFY POH'
  };
}

function createOperationalReleaseSnapshot(plan, request, actor) {
  return {
    version: 'NGA-OPERATIONAL-RELEASE-2026-08',
    releaseId: `REL-${randomUUID().slice(0, 8).toUpperCase()}`,
    releasedAt: new Date().toISOString(),
    releasedBy: actor,
    bookingReference: request.id,
    flightInfo: {
      operatorIcao: plan.operatorIcao,
      flightReference: plan.flightReference,
      flightNumber: plan.flightNumber,
      aircraftRegistration: plan.aircraftRegistration,
      aircraftModel: plan.aircraftModel,
      aircraftCode: plan.aircraftCode,
      flightRules: plan.flightRules,
      dateUtc: plan.dateUtc
    },
    schedule: {
      timeZone: plan.departureTimeZone,
      localTimeOccurrence: plan.departureTimeOccurrence,
      localDeparture: plan.scheduledOutLocal,
      utcDeparture: plan.scheduledOutUtc,
      eobt: plan.scheduledOut,
      plannedOff: plan.scheduledOff,
      plannedOn: plan.scheduledOn,
      plannedIn: plan.scheduledIn,
      estimatedEnrouteMinutes: plan.estimatedEnrouteMinutes
    },
    route: {
      departure: plan.departure,
      destination: plan.destination,
      depRunway: plan.depRunway,
      arrRunway: plan.arrRunway,
      routing: plan.route,
      alternate: plan.alternate,
      alternateRoute: plan.alternateRoute
    },
    fuel: {
      blockFuelGal: plan.blockFuelGal,
      taxiFuelGal: plan.taxiFuelGal,
      tripFuelGal: plan.tripFuelGal,
      contingencyFuelGal: plan.contingencyFuelGal,
      alternateFuelGal: plan.alternateFuelGal,
      finalReserveFuelGal: plan.finalReserveFuelGal,
      extraFuelGal: plan.extraFuelGal
    },
    massAndBalance: {
      zeroFuelWeightLb: plan.zeroFuelWeightLb,
      rampWeightLb: plan.rampWeightLb,
      takeoffWeightLb: plan.takeoffWeightLb,
      landingWeightLb: plan.landingWeightLb,
      takeoffCgIn: plan.takeoffCgIn,
      gearUpCgIn: plan.takeoffGearUpCgIn,
      landingCgIn: plan.landingCgIn,
      passengerWeightSource: plan.passengerWeightSource,
      baggageWeightSource: plan.baggageWeightSource
    },
    briefing: {
      notamReviewAccepted: plan.notamReviewAccepted,
      airspaceReviewAccepted: plan.airspaceReviewAccepted,
      remarks: plan.briefingRemarks,
      reviewedAt: plan.briefingReviewedAt
    },
    performance: plan.performanceSnapshot,
    releaseChecks: plan.releaseChecks,
    aircraftStatus: {
      serviceability: aircraftOperationalStatus.serviceability,
      fuelOnBoardGal: aircraftOperationalStatus.fuelOnBoardGal,
      oilQuarts: aircraftOperationalStatus.oilQuarts,
      tachHours: aircraftOperationalStatus.tachHours,
      updatedAt: aircraftOperationalStatus.updatedAt,
      updatedBy: aircraftOperationalStatus.updatedBy
    }
  };
}

function operationalReleasePanelState(request) {
  const plan = request?.operationalFlightPlan
    ? normalizeOperationalFlightPlan(request.operationalFlightPlan, request)
    : null;
  const checks = normalizeOperationalReleaseChecks(plan?.releaseChecks);
  const passengers = getRequestPassengers(request);
  const signedAgreements = passengers.filter(passenger => passenger.agreementSignedAt).length;
  const documentsReady = request?.manualFlight === true || (passengers.length > 0 && signedAgreements === passengers.length);
  const weightBalanceWithinLimits = Boolean(plan
    && plan.crewWeightLb > 0
    && plan.baggageWeightLb <= plan.baggageLimitLb
    && plan.fuelWeightLb <= plan.fuelCapacityLb
    && plan.zeroFuelWeightLb <= plan.maxZeroFuelWeightLb
    && plan.rampWeightLb <= plan.maxRampWeightLb
    && plan.takeoffWeightLb <= plan.maxTakeoffWeightLb
    && plan.landingWeightLb <= plan.maxLandingWeightLb
    && plan.takeoffCgIn >= plan.forwardCgLimitIn
    && plan.takeoffCgIn <= plan.aftCgLimitIn);
  const blockFuelGal = Number(plan?.blockFuelGal);
  const fuelRecord = aircraftOperationalStatus.fuelOnBoardGal;
  const fuelOnBoardGal = fuelRecord === null || fuelRecord === undefined || String(fuelRecord).trim() === '' ? Number.NaN : Number(fuelRecord);
  const fuelQuantityReady = Number.isFinite(blockFuelGal)
    && blockFuelGal > 0
    && blockFuelGal <= Number(plan?.fuelCapacityGal || 0)
    && Number.isFinite(fuelOnBoardGal)
    && fuelOnBoardGal >= blockFuelGal;
  const usablePerformanceStatus = status => ['ADVISORY PASS', 'CAUTION / REVIEW'].includes(String(status || '').toUpperCase());
  const hasPerformanceNumber = value => value !== null && value !== undefined && String(value).trim() !== '' && Number.isFinite(Number(value));
  const departurePerformance = plan?.performanceSnapshot?.departure;
  const arrivalPerformance = plan?.performanceSnapshot?.arrival;
  const performanceSnapshotReady = Boolean(
    operationalPerformanceSnapshotMatchesPlan(plan)
    && departurePerformance?.runway
    && arrivalPerformance?.runway
    && usablePerformanceStatus(departurePerformance.status)
    && usablePerformanceStatus(arrivalPerformance.status)
    && hasPerformanceNumber(departurePerformance.requiredDistanceFt)
    && hasPerformanceNumber(departurePerformance.runwayMarginFt)
    && Number(departurePerformance.runwayMarginFt) >= 0
    && hasPerformanceNumber(arrivalPerformance.requiredDistanceFt)
    && hasPerformanceNumber(arrivalPerformance.runwayMarginFt)
    && Number(arrivalPerformance.runwayMarginFt) >= 0
  );
  const items = {
    weather: {
      ready: Boolean(checks.weather.completed && plan?.notamReviewAccepted && plan?.airspaceReviewAccepted),
      confirmedAt: checks.weather.completedAt,
      confirmedBy: checks.weather.completedBy,
      detail: plan?.notamReviewAccepted && plan?.airspaceReviewAccepted ? 'Weather, NOTAM and airspace review acknowledged' : 'Complete weather, NOTAM and airspace review'
    },
    performance: {
      ready: Boolean(checks.performance.completed && performanceSnapshotReady),
      confirmedAt: checks.performance.completedAt,
      confirmedBy: checks.performance.completedBy,
      detail: performanceSnapshotReady
        ? `Departure ${departurePerformance.status} / arrival ${arrivalPerformance.status}`
        : plan?.performanceSnapshot?.departure?.runway && plan?.performanceSnapshot?.arrival?.runway
          ? 'Performance snapshot is incomplete or outside limits / recalculate and review'
          : 'Capture both runway performance snapshots'
    },
    weightBalance: {
      ready: Boolean(checks.weightBalance.completed && weightBalanceWithinLimits),
      confirmedAt: checks.weightBalance.completedAt,
      confirmedBy: checks.weightBalance.completedBy,
      detail: weightBalanceWithinLimits ? `TOW ${plan?.takeoffWeightLb || 0} LB / CG ${plan?.takeoffCgIn || 0} IN` : 'Resolve mass, balance, or loading limits'
    },
    fuel: {
      ready: Boolean(checks.fuel.completed && fuelQuantityReady),
      confirmedAt: checks.fuel.completedAt,
      confirmedBy: checks.fuel.completedBy,
      detail: blockFuelGal > 0
        ? `Block ${blockFuelGal} USG / onboard ${Number.isFinite(fuelOnBoardGal) ? `${fuelOnBoardGal} USG` : 'not recorded'}`
        : 'Enter and verify block fuel'
    },
    documents: {
      ready: documentsReady,
      confirmedAt: '',
      confirmedBy: '',
      detail: request?.manualFlight ? 'No passenger documents required' : `${signedAgreements}/${passengers.length} passenger agreements signed`
    },
    aircraft: {
      ready: aircraftOperationalStatus.serviceability === 'SERVICEABLE',
      confirmedAt: aircraftOperationalStatus.updatedAt,
      confirmedBy: aircraftOperationalStatus.updatedBy,
      detail: `${aircraftOperationalStatus.serviceability}${aircraftOperationalStatus.statusNote ? ` / ${aircraftOperationalStatus.statusNote}` : ''}`
    }
  };
  const routeReady = Boolean(
    /^[A-Z0-9]{4}$/.test(String(plan?.departure || ''))
    && /^[A-Z0-9]{4}$/.test(String(plan?.destination || ''))
    && plan?.route
    && plan?.depRunway
    && plan?.arrRunway
  );
  const scheduleReady = Boolean(
    plan?.flightReference
    && /^\d{4}-\d{2}-\d{2}$/.test(String(plan?.dateUtc || ''))
    && /^\d{2}:\d{2}$/.test(String(plan?.scheduledOutLocal || ''))
    && /^\d{2}:\d{2}$/.test(String(plan?.scheduledOutUtc || ''))
    && Number(plan?.estimatedEnrouteMinutes) > 0
  );
  const commanderReady = Boolean(plan?.commanderName || (request?.crew?.commander && request.crew.commander !== 'UNASSIGNED'));
  const blockers = [];
  if (!plan) blockers.push('SAVE THE OFP DRAFT');
  if(plan && plan.aircraftRegistration!=='OH-PMK')blockers.push('NO VERIFIED AIRCRAFT PROFILE FOR THIS REGISTRATION');
  if(request?.importProvenance && !plan?.importReviewed)blockers.push('VERIFY IMPORTED FIELDS IN THE OFP');
  if (plan && !scheduleReady) blockers.push('COMPLETE FLIGHT REFERENCE AND SCHEDULE');
  if (plan && !routeReady) blockers.push('COMPLETE ROUTE AND RUNWAYS');
  if (!commanderReady) blockers.push('ASSIGN THE COMMANDER');
  Object.entries(items).forEach(([key, item]) => {
    if (!item.ready) blockers.push(`${key.replace(/([A-Z])/g, ' $1').toUpperCase()} OPEN`);
  });
  return {
    ready: blockers.length === 0,
    released: Boolean(plan?.releaseAccepted && plan?.releaseSnapshot?.releaseId),
    releaseId: plan?.releaseSnapshot?.releaseId || '',
    releasedAt: plan?.releaseSnapshot?.releasedAt || '',
    releasedBy: plan?.releaseSnapshot?.releasedBy || '',
    routeReady,
    scheduleReady,
    commanderReady,
    items,
    blockers
  };
}

function movementTimeZone(plan, request, phase) {
  const arrivalPhase = ['on', 'in'].includes(String(phase || '').toLowerCase());
  const airport = arrivalPhase
    ? (plan?.destination || request?.arr)
    : (plan?.departure || request?.dep);
  return arrivalPhase
    ? bookingAirportTimeZone(airport)
    : (plan?.departureTimeZone || bookingAirportTimeZone(airport));
}

function movementLocalDate(plan, phase, timeZone) {
  const fallbackDate = String(plan?.dateUtc || '').match(/^\d{4}-\d{2}-\d{2}$/)?.[0]
    || new Date().toISOString().slice(0, 10);
  const schedule = ofpSmartSchedule(
    fallbackDate,
    plan?.scheduledOutLocal,
    plan?.departureTimeZone || bookingAirportTimeZone(plan?.departure),
    plan?.estimatedEnrouteMinutes,
    plan?.departureTimeOccurrence
  );
  const scheduleKey = ['out', 'off', 'on', 'in'].includes(String(phase || '').toLowerCase())
    ? String(phase).toLowerCase()
    : 'out';
  const targetInstant = schedule?.[scheduleKey]?.instant;
  if (!targetInstant) return fallbackDate;
  const parts = ofpTimeZoneParts(new Date(targetInstant), timeZone);
  return `${parts.year}-${parts.month}-${parts.day}`;
}

function movementTimestamp(now = new Date(), timeZone = 'UTC') {
  const clock = ofpDualClock(now, 0, timeZone);
  return {
    value: clock.value,
    instant: clock.instant,
    timeZone,
    localDate: clock.localDate,
    utcDate: clock.utcDate
  };
}

function manualMovementTimestamp(localTime, flightDate, timeZone = 'UTC', occurrence = 'EARLIER') {
  const match = String(localTime || '').trim().match(/^(\d{1,2}):(\d{2})$/);
  if (!match) return null;
  const hour = Number(match[1]);
  const minute = Number(match[2]);
  if (!Number.isInteger(hour) || !Number.isInteger(minute) || hour > 23 || minute > 59) return null;
  const local = `${String(hour).padStart(2, '0')}:${String(minute).padStart(2, '0')}`;
  const resolved = ofpLocalFlightInstant(flightDate, local, timeZone, occurrence);
  if (!resolved?.instant) return null;
  const clock = ofpDualClock(resolved.instant, 0, resolved.timeZone);
  return {
    value: clock.value,
    instant: clock.instant,
    timeZone: resolved.timeZone,
    localDate: clock.localDate,
    utcDate: clock.utcDate,
    occurrence: resolved.occurrence
  };
}

function reimbursementStatementDefaults(request) {
  const flightHours = Math.max(1, Math.round(Number(request.estimatedFlightMinutes || 60) / 60));
  return {
    statementDate: '',
    dueDate: '',
    deliveryDate: '',
    crewName: request.crew?.commander && request.crew.commander !== 'UNASSIGNED' ? request.crew.commander : 'FLIGHT CREW',
    crewEmail: '',
    crewPhone: '',
    passengerNumber: '0',
    payerName: '',
    payerEmail: '',
    payerPhone: '',
    bankName: '',
    accountName: '',
    iban: '',
    bic: '',
    siirtoPhone: '',
    paymentReference: request.id,
    charges: [
      { description: 'Fuel Charge (AVGAS) 100LL', quantity: `${flightHours * 10} US Gal`, unitPrice: '0.00', amount: '0.00' },
      { description: 'Aircraft operating costs', quantity: `${flightHours} (H)`, unitPrice: '400.00', amount: String(flightHours * 400) },
      { description: `Airport Fees (${request.dep || 'DEP'}) DEP/ARR`, quantity: '1', unitPrice: '0.00', amount: '0.00' },
      { description: request.extras ? `Passenger (${request.extras})` : 'Passenger extras', quantity: '1', unitPrice: '0.00', amount: '0.00' }
    ]
  };
}

async function createReimbursementStatementPdf(request) {
  const statement = { ...reimbursementStatementDefaults(request), ...(request.reimbursementStatement || {}) };
  const passengers = getRequestPassengers(request);
  const passengerIndex = Math.max(0, Math.min(passengers.length - 1, Number(statement.passengerNumber) || 0));
  const passenger = passengers[passengerIndex] || passengers[0] || {};
  const payerName = statement.payerName || passenger.name || statement.passengerName || 'PASSENGER';
  const payerEmail = statement.payerEmail || passenger.email || statement.passengerEmail || '---';
  const payerPhone = statement.payerPhone || passenger.phone || statement.passengerPhone || '---';
  const charges = (statement.charges?.length ? statement.charges : reimbursementStatementDefaults(request).charges).slice(0, 8);
  const total = charges.reduce((sum, charge) => sum + reimbursementPdfNumber(charge.amount), 0);
  const dueAmount = total / 2;
  const navy = rgb(3 / 255, 28 / 255, 69 / 255);
  const paleBlue = rgb(231 / 255, 246 / 255, 1);
  const ink = rgb(17 / 255, 17 / 255, 17 / 255);
  const muted = rgb(82 / 255, 82 / 255, 82 / 255);
  const white = rgb(1, 1, 1);
  const pdfDoc = await PDFDocument.create();
  const courier = await pdfDoc.embedFont(StandardFonts.Courier);
  const courierBold = await pdfDoc.embedFont(StandardFonts.CourierBold);
  const titleFont = await pdfDoc.embedFont(StandardFonts.HelveticaBold);
  const page = pdfDoc.addPage([595.28, 841.89]);
  const draw = (value, x, y, size, font = courier, color = ink, limit = 75) => page.drawText(reimbursementPdfText(value, limit), { x, y, size, font, color });

  page.drawRectangle({ x: 0, y: 0, width: 595.28, height: 841.89, color: white });
  draw('PRIVATE FLIGHT', 48, 792, 25, titleFont, ink, 30);
  draw('REIMBURSEMENT STATEMENT', 48, 756, 12, courierBold, ink, 32);
  draw(`${request.dep || '---'}-${request.arr || '---'}`, 275, 756, 12, courierBold, ink, 20);

  try {
    const logo = await pdfDoc.embedPng(fs.readFileSync(path.join(__dirname, 'public', 'nga-private-aviation-logo.png')));
    const scaled = logo.scaleToFit(115, 95);
    page.drawImage(logo, { x: 432, y: 729, width: scaled.width, height: scaled.height });
  } catch (error) {
    draw('NGA PRIVATE AVIATION', 402, 766, 9, courierBold, navy, 25);
  }

  draw('FLIGHT CREW', 48, 720, 12, courierBold);
  draw(statement.payerName || statement.payerEmail ? 'COST COVERED BY' : 'PASSENGER', 355, 720, 12, courierBold);
  draw(statement.crewName || 'FLIGHT CREW', 48, 692, 12, courierBold, ink, 35);
  draw(statement.crewEmail || '---', 48, 675, 10, courier, muted, 38);
  draw(statement.crewPhone || '---', 48, 660, 10, courier, muted, 38);
  draw(`Date: ${statement.statementDate || '---'}`, 48, 645, 10, courier, muted, 38);
  draw(payerName, 355, 692, 12, courierBold, ink, 32);
  draw(payerEmail, 355, 675, 10, courier, muted, 38);
  draw(payerPhone, 355, 660, 10, courier, muted, 38);
  draw(`Date: ${statement.statementDate || '---'}`, 355, 645, 10, courier, muted, 38);
  page.drawLine({ start: { x: 48, y: 626 }, end: { x: 547, y: 626 }, thickness: 1.2, color: navy });

  draw('Reimbursement of proportional flight costs under EASA NCO.GEN.103.', 115, 596, 10, courier, muted, 70);
  draw('This is not a commercial transport service - Private Flight operated under', 75, 578, 10, courier, muted, 76);
  draw('non-commercial NCO provisions.', 210, 560, 10, courier, muted, 38);

  page.drawRectangle({ x: 48, y: 514, width: 499, height: 31, color: navy });
  draw('DESCRIPTION OF CHARGES', 64, 524, 13, courierBold, white, 35);
  const columns = [48, 282, 352, 447, 547];
  const tableTop = 488;
  const rowHeight = charges.length > 6 ? 20 : charges.length > 4 ? 24 : 30;
  const rowTextOffset = Math.max(7, Math.round((rowHeight - 9) / 2));
  const headers = ['Description', 'Quantity', 'Unit Price (EUR)', 'Amount (EUR)'];
  headers.forEach((header, index) => draw(header, columns[index] + 6, tableTop - 15, 8.5, courierBold, ink, index === 0 ? 32 : 20));
  for (let row = 0; row < charges.length; row += 1) {
    const y = tableTop - 30 - (row * rowHeight);
    page.drawRectangle({ x: 48, y, width: 499, height: rowHeight, color: paleBlue });
    columns.slice(1, -1).forEach(x => page.drawLine({ start: { x, y }, end: { x, y: y + rowHeight }, thickness: 0.8, color: white }));
    page.drawLine({ start: { x: 48, y }, end: { x: 547, y }, thickness: 0.8, color: white });
    if (row < charges.length) {
      const charge = charges[row];
      draw(charge.description, 54, y + rowTextOffset, 8.5, courier, muted, 42);
      draw(charge.quantity, 289, y + rowTextOffset, 8.5, courier, muted, 11);
      draw(reimbursementPdfMoney(charge.unitPrice), 359, y + rowTextOffset, 8.5, courier, muted, 14);
      draw(reimbursementPdfMoney(charge.amount), 454, y + rowTextOffset, 8.5, courier, muted, 14);
    }
  }

  const lowerY = 240;
  draw('DUE DATE (48H)', 50, lowerY + 42, 10, courier);
  draw(`: ${statement.dueDate || '---'}`, 147, lowerY + 42, 10, courier, muted, 28);
  draw('DELIVERY DATE', 50, lowerY + 27, 10, courier);
  draw(`: ${statement.deliveryDate || '---'}`, 147, lowerY + 27, 10, courier, muted, 28);
  draw('Payment must be made within 48 hours of', 50, lowerY - 30, 9, courier, muted, 43);
  draw('the departure date, by bank transfer.', 50, lowerY - 43, 9, courier, muted, 43);

  page.drawRectangle({ x: 314, y: lowerY + 66, width: 233, height: 30, color: navy });
  draw('BANK DETAILS', 343, lowerY + 76, 13, courierBold, white, 25);
  page.drawRectangle({ x: 314, y: lowerY - 53, width: 233, height: 103, color: rgb(.92, .92, .92) });
  draw(`Bank: ${statement.bankName || '---'}`, 326, lowerY + 30, 10, courier, muted, 31);
  draw(`Account Name: ${statement.accountName || '---'}`, 326, lowerY + 14, 10, courier, muted, 31);
  draw(`IBAN: ${statement.iban || '---'}`, 326, lowerY - 2, 10, courier, muted, 31);
  draw(`BIC: ${statement.bic || '---'}`, 326, lowerY - 18, 10, courier, muted, 31);
  draw(`Payment Reference: ${statement.paymentReference || request.id}`, 326, lowerY - 34, 9, courier, muted, 34);
  page.drawLine({ start: { x: 48, y: 165 }, end: { x: 547, y: 165 }, thickness: 1.2, color: navy });
  draw('CHARGES:', 335, 140, 12, courierBold, ink, 16);
  draw(String(charges.length), 420, 140, 12, courierBold, ink, 4);
  draw('PER PASSENGER:', 335, 117, 12, courierBold, ink, 20);
  draw(reimbursementPdfMoney(dueAmount / Math.max(1, Number(request.seats || passengers.length || 1))), 440, 117, 10, courier, muted, 16);
  draw('TOTAL FLIGHT COST:', 335, 94, 12, courierBold, ink, 25);
  draw(reimbursementPdfMoney(total), 467, 94, 10, courierBold, ink, 14);
  draw('DUE AMOUNT:', 335, 71, 12, courierBold, ink, 19);
  draw(reimbursementPdfMoney(dueAmount), 440, 71, 10, courierBold, ink, 16);
  draw('PAGE 1/1', 490, 34, 9, courier, muted, 12);
  return Buffer.from(await pdfDoc.save());
}

function ofpPdfText(value, fallback = '.....', limit = 90) {
  const text = String(value ?? '').replace(/\s+/g, ' ').trim() || fallback;
  return text.length > limit ? `${text.slice(0, Math.max(0, limit - 3))}...` : text;
}

function ofpPdfDuration(minutes) {
  const total = Math.max(0, Math.round(Number(minutes) || 0));
  return `${String(Math.floor(total / 60)).padStart(2, '0')}${String(total % 60).padStart(2, '0')}`;
}

async function createOperationalFlightPlanPdf(request, withPreview = false) {
  const plan = normalizeOperationalFlightPlan(request.operationalFlightPlan || operationalFlightPlanDefaults(request), request);
  const wbProfile = AIRCRAFT_WEIGHT_BALANCE_PROFILE;
  const pdfDoc = await PDFDocument.create();
  pdfDoc.registerFontkit(fontkit);
  const courier = await pdfDoc.embedFont(fs.readFileSync(path.join(__dirname, 'cour.ttf')), { subset: true });
  const courierBold = await pdfDoc.embedFont(StandardFonts.CourierBold);
  const sansBold = await pdfDoc.embedFont(StandardFonts.HelveticaBold);
  const ink = rgb(20 / 255, 20 / 255, 20 / 255);
  const muted = rgb(96 / 255, 96 / 255, 96 / 255);
  const navy = rgb(3 / 255, 28 / 255, 69 / 255);
  const green = rgb(25 / 255, 190 / 255, 23 / 255);
  const lightGrid = rgb(210 / 255, 210 / 255, 210 / 255);
  const width = 595.5;
  const height = 842.25;
  const templateImages = await Promise.all([1, 2, 3].map(pageNumber => (
    pdfDoc.embedPng(fs.readFileSync(path.join(__dirname, 'data', `ofp-template-page-${pageNumber}.png`)))
  )));
  const pages = templateImages.map(image => {
    const page = pdfDoc.addPage([width, height]);
    page.drawImage(image, { x: 0, y: 0, width, height });
    return page;
  });
  const [page1, page2, page3] = pages;
  const previewPages = withPreview ? pages.map((page, index) => capturePdfPage(page, {
    width, height, courier, courierBold,
    background: `data:image/png;base64,${fs.readFileSync(path.join(__dirname, 'data', `ofp-template-page-${index + 1}.png`)).toString('base64')}`
  })) : null;
  const clean = (value, fallback = '......', max = 96) => ofpPdfText(value, fallback, max).toUpperCase();
  const fitSize = (font, value, size, maxWidth) => {
    if (!maxWidth) return size;
    const measured = font.widthOfTextAtSize(value, size);
    return measured > maxWidth ? Math.max(6.8, size * (maxWidth / measured)) : size;
  };
  const drawTop = (page, value, x, top, size = 10.8, options = {}) => {
    const font = options.font || courier;
    const text = clean(value, options.fallback ?? '......', options.maxChars || 96);
    const actualSize = fitSize(font, text, size, options.maxWidth);
    page.drawText(text, { x, y: height - top - actualSize, size: actualSize, font, color: options.color || ink });
    return actualSize;
  };
  const drawRightTop = (page, value, right, top, size = 10.8, options = {}) => {
    const font = options.font || courier;
    const text = clean(value, options.fallback ?? '......', options.maxChars || 96);
    const actualSize = fitSize(font, text, size, options.maxWidth);
    page.drawText(text, {
      x: right - font.widthOfTextAtSize(text, actualSize),
      y: height - top - actualSize,
      size: actualSize,
      font,
      color: options.color || ink
    });
  };
  const formatDate = value => {
    const match = String(value || '').match(/^(\d{4})-(\d{2})-(\d{2})/);
    return match ? `${match[3]}/${match[2]}/${match[1]}` : 'DD/MM/YYYY';
  };
  const utcPart = value => String(value || '').toUpperCase().match(/\d{4}Z/)?.[0] || '----Z';
  const timeValue = value => clean(value, '......Z', 18);
  const fuelTime = minutes => {
    const total = Math.max(0, Math.round(Number(minutes) || 0));
    return `${String(Math.floor(total / 60)).padStart(total >= 60 ? 2 : 1, '0')}.${String(total % 60).padStart(2, '0')}`;
  };
  const fuelMinutes = gallons => (Number(gallons || 0) / Math.max(Number(plan.fuelFlowGph || 0), 0.1)) * 60;
  const airportDisplay = code => {
    const airport = bookingAirports.find(item => item.icao === code);
    return airport?.short ? `${code}/${airport.short}` : code;
  };
  const registration = plan.aircraftRegistration || 'REG TBD';
  const model = plan.aircraftModel || 'PA28-200R';
  const flightReference = plan.flightReference || request.id || 'INTERNAL-FLIGHT';
  const rawCruiseLevel = String(plan.cruiseFlightLevel || '').trim().toUpperCase();
  const compactCruiseLevel = rawCruiseLevel.replace(/\s+/g, '');
  const flightLevelMatch = compactCruiseLevel.match(/^(?:FL)?(\d{2,3})$/);
  const cruiseLevel = flightLevelMatch
    ? {
        prefix:'FL',
        value:flightLevelMatch[1].padStart(3, '0'),
        combined:`FL${flightLevelMatch[1].padStart(3, '0')}`
      }
    : {
        prefix:'',
        value:rawCruiseLevel || (String(plan.flightRules || '').toUpperCase() === 'IFR' ? 'TBD' : 'VFR'),
        combined:rawCruiseLevel || (String(plan.flightRules || '').toUpperCase() === 'IFR' ? 'TBD' : 'VFR')
      };
  const headerDate = `${formatDate(plan.dateUtc)}/${utcPart(plan.estimatedOff || plan.scheduledOff)}`;
  const pageFooter = (page, pageNumber, top = 785.7) => {
    drawTop(page, `${registration}  - ${model}`, pageNumber === 3 ? 242.2 : 253.3, top, 11, { maxWidth: 160 });
    drawTop(page, `Page ${pageNumber} of 3`, pageNumber === 3 ? 468.8 : 463.5, pageNumber === 3 ? 762.8 : 797.8, 10.5, { maxWidth: 82, fallback: '' });
  };

  drawTop(page1, registration, 48.6, 28.7, 11.2, { font: courierBold, maxWidth: 68 });
  drawTop(page1, model, 126.3, 28.7, 11.2, { font: courierBold, maxWidth: 88 });
  drawTop(page1, flightReference, 226.7, 28.7, 11.2, { font: courierBold, maxWidth: 86 });
  drawTop(page1, headerDate, 321.2, 28.7, 11.2, { font: courierBold, maxWidth: 120 });
  drawTop(page1, `${registration} ${formatDate(plan.dateUtc)}`, 51, 92, 10.5, { maxWidth: 120 });
  drawTop(page1, `${model} ${plan.aircraftCode || 'PA28'}`, 51, 104, 10.5, { maxWidth: 122 });
  drawTop(page1, `ICAO FIN ${registration}`, 51, 116, 10.5, { maxWidth: 125 });
  drawRightTop(page1, `${airportDisplay(plan.departure)} - ${airportDisplay(plan.destination)}`, 570.6, 87.2, 10.5, { maxWidth: 142 });
  drawRightTop(page1, `(PIC)-${plan.commanderName || 'NOT ASSIGNED'}`, 570.6, 99.2, 10.5, { maxWidth: 142 });
  drawRightTop(page1, `FIN ${plan.commanderPhone || 'PHONE NOT ENTERED'}`, 570.6, 111.2, 10.5, { maxWidth: 142 });
  drawRightTop(page1, plan.callsign || 'NGA PRIVATE AVIATION', 570.6, 123.2, 10.5, { maxWidth: 142 });
  const timeRows = [
    [plan.estimatedOut, plan.scheduledOut, plan.actualOut],
    [plan.estimatedOff, plan.scheduledOff, plan.actualOff],
    [plan.estimatedOn, plan.scheduledOn, plan.actualOn],
    [plan.estimatedIn, plan.scheduledIn, plan.actualIn]
  ];
  [199.7, 224.8, 250, 275].forEach((top, index) => {
    drawTop(page1, timeValue(timeRows[index][0]), 147.6, top, 10.5, { maxWidth: 78 });
    drawTop(page1, timeValue(timeRows[index][1]), 260, top, 10.5, { maxWidth: 78 });
    drawTop(page1, timeValue(timeRows[index][2]), 378.7, top, 10.5, { maxWidth: 54 });
  });
  drawTop(page1, ofpPdfDuration(plan.estimatedEnrouteMinutes + 15), 147.6, 300.2, 10.5, { maxWidth: 42 });
  drawTop(page1, '......', 378.7, 300.2, 10.5, { maxWidth: 42 });
  drawTop(page1, 'BRIEF', 189.1, 393.2, 10.5, { fallback: '' });
  drawTop(page1, cruiseLevel.prefix, 237.2, 393.2, 10.5, { fallback: '' });
  drawTop(page1, cruiseLevel.value, 275.1, 393.2, 10.5, { maxWidth: 42 });
  drawTop(page1, 'SPD', 313.7, 393.2, 10.5, { fallback: '' });
  drawTop(page1, plan.cruiseSpeedKt, 340.2, 393.2, 10.5, { maxWidth: 30 });
  drawTop(page1, 'EET', 382.4, 393.2, 10.5, { fallback: '' });
  drawTop(page1, plan.estimatedEnrouteMinutes, 418.4, 393.2, 10.5, { maxWidth: 28 });
  drawTop(page1, 'ICAO', 237.2, 405.2, 10.5, { fallback: '' });
  drawTop(page1, plan.flightRules || 'VFR', 270.1, 405.2, 10.5, { maxWidth: 28 });
  drawTop(page1, 'DIST', 307.7, 405.2, 10.5, { fallback: '' });
  drawTop(page1, `${plan.distanceNm}NM`, 343.3, 405.2, 10.5, { maxWidth: 36 });
  drawTop(page1, 'BURN', 382.4, 405.2, 10.5, { fallback: '' });
  drawTop(page1, plan.tripFuelGal, 420.1, 405.2, 10.5, { maxWidth: 28 });
  const routeText = clean(plan.route || `${plan.departure} DCT ${plan.destination}`, 'PILOT ROUTE REQUIRED', 68);
  drawTop(page1, `DEP ${plan.departure} RWY ${plan.depRunway || 'TBD'} SID ${plan.departureProcedure || 'PILOT'} ROUTE ${routeText}`, 49.5, 457.6, 10.2, { maxWidth: 480, maxChars: 84 });
  drawTop(page1, `ARR ${plan.destination} RWY ${plan.arrRunway || 'TBD'} STAR ${plan.arrivalProcedure || 'PILOT'} APCH ${plan.approachProcedure || 'PILOT'}`, 49.5, 471.1, 10.2, { maxWidth: 475, maxChars: 82 });
  if (plan.clearance) drawTop(page1, plan.clearance, 49.5, 526, 10.2, { maxWidth: 475, maxChars: 76 });
  drawTop(page1, '---------------------', 207, 588.1, 10.5, { fallback: '' });
  drawTop(page1, `ALTN     ${airportDisplay(plan.alternate || 'TBD')}     ${cruiseLevel.combined}   DIS ${plan.alternateDistanceNm}NM  EET ${plan.alternateEetMinutes}MIN  BURN ${plan.alternateFuelGal}`, 48.6, 601.2, 10.2, { maxWidth: 470 });
  drawTop(page1, `ROUTE ${plan.alternateRoute || 'PILOT ALTERNATE REVIEW REQUIRED'}`, 41.4, 619, 10.2, { maxWidth: 490, maxChars: 78 });
  pageFooter(page1, 1);

  drawTop(page2, registration, 58.2, 26.5, 11.2, { font: courierBold, maxWidth: 72 });
  drawTop(page2, model, 141.2, 26.7, 11.2, { font: courierBold, maxWidth: 82 });
  drawTop(page2, 'ARPT', 169.7, 136.1, 10.5, { fallback: '' });
  drawTop(page2, 'FUEL', 219.5, 136.1, 10.5, { fallback: '' });
  drawTop(page2, 'TIME', 264.9, 136, 10.5, { fallback: '' });
  drawTop(page2, 'ACTUAL', 480.3, 136.3, 10.5, { fallback: '' });
  const fuelRows = [
    [plan.departure, plan.taxiFuelGal, fuelMinutes(plan.taxiFuelGal), 156.4],
    [plan.destination, plan.tripFuelGal, plan.estimatedEnrouteMinutes, 172.8],
    ['', plan.contingencyFuelGal, fuelMinutes(plan.contingencyFuelGal), 188.1],
    [plan.alternate || 'TBD', plan.alternateFuelGal, plan.alternateEetMinutes, 203.9],
    ['', plan.finalReserveFuelGal, fuelMinutes(plan.finalReserveFuelGal), 220.5],
    ['', plan.extraFuelGal, fuelMinutes(plan.extraFuelGal), 236.6]
  ];
  fuelRows.forEach(([airport, gallons, minutes, top]) => {
    if (airport) drawTop(page2, airport, 176.8, top, 10.5, { maxWidth: 34 });
    drawTop(page2, gallons, 219.5, top, 10.5, { maxWidth: 32 });
    drawTop(page2, fuelTime(minutes), 266.3, top, 10.5, { maxWidth: 34 });
  });
  drawTop(page2, plan.blockFuelGal, 214, 267, 10.5, { maxWidth: 38 });
  drawTop(page2, fuelTime(plan.blockFuelGal / Math.max(plan.fuelFlowGph, 0.1) * 60), 266.3, 267, 10.5, { maxWidth: 42 });
  const departureFuelLb = ofpRound(Math.max(0, plan.fuelWeightLb - (plan.taxiFuelGal * wbProfile.fuelWeightPerGallonLbs)), 1);
  const tripBurnLb = ofpRound(plan.tripFuelGal * wbProfile.fuelWeightPerGallonLbs, 1);
  const arrivalFuelLb = ofpRound(Math.max(0, departureFuelLb - tripBurnLb), 1);
  drawTop(page2, `${plan.fuelWeightLb} LB`, 480.3, 161.6, 10.5, { maxWidth: 62 });
  drawTop(page2, `${departureFuelLb} LB`, 480.3, 186.3, 10.5, { maxWidth: 62 });
  drawTop(page2, `${tripBurnLb} LB`, 480.3, 211.7, 10.5, { maxWidth: 62 });
  drawTop(page2, `${arrivalFuelLb} LB`, 480.3, 237.1, 10.5, { maxWidth: 62 });
  const passengerCount = getRequestPassengers(request).length;
  const manifestRows = [
    [plan.releaseAccepted ? '1' : '0', '', plan.releaseAccepted ? utcPart(plan.actualOut || plan.estimatedOut) : '......', 367.3],
    [wbProfile.basicEmptyWeightLbs, '-----', wbProfile.basicEmptyWeightLbs, 392.4],
    [passengerCount, '3', passengerCount, 417.8],
    [plan.baggageWeightLb, wbProfile.stations.baggage.weightLimitLbs, plan.baggageWeightLb, 441.2],
    [plan.zeroFuelWeightLb, wbProfile.maxZeroFuelWeightLbs, plan.zeroFuelWeightLb, 467.6],
    [plan.fuelWeightLb, wbProfile.stations.fuel.weightLimitLbs, plan.fuelWeightLb, 491.1],
    [plan.rampWeightLb, wbProfile.maxRampWeightLbs, plan.rampWeightLb, 514.7],
    [plan.takeoffWeightLb, wbProfile.maxTakeoffWeightLbs, plan.takeoffWeightLb, 539.9],
    [plan.stabTrim || '------', '+/-5', plan.stabTrim || '......', 565],
    [plan.landingWeightLb, wbProfile.maxLandingWeightLbs, plan.landingWeightLb, 590.1]
  ];
  manifestRows.forEach(([estimated, maximum, actual, top]) => {
    drawTop(page2, estimated, 147.9, top, 10.2, { maxWidth: 48 });
    if (String(maximum || '').trim()) drawTop(page2, maximum, 214.3, top, 10.2, { maxWidth: 42 });
    drawTop(page2, actual, 260.6, top, 10.2, { maxWidth: 48 });
  });
  drawTop(page2, 'DISPATCHER, EFIN HELSINKI', 56.2, 669.7, 10.5, { fallback: '', maxWidth: 190 });
  drawTop(page2, `CAPTAIN ${plan.releaseAccepted ? (plan.releaseName || plan.commanderName || 'SIGNED') : '..............'}`, 56.2, 702.4, 10.5, { maxWidth: 170 });
  drawTop(page2, `PIC ${plan.commanderName || '...............'}`, 241.3, 702.4, 10.5, { maxWidth: 145 });
  pageFooter(page2, 2, 762.8);

  drawTop(page3, registration, 55.1, 25.7, 11.2, { font: courierBold, maxWidth: 72 });
  drawTop(page3, model, 141.2, 26.7, 11.2, { font: courierBold, maxWidth: 82 });
  const takeoffFuelLb = ofpRound(Math.max(0, plan.fuelWeightLb - (plan.taxiFuelGal * wbProfile.fuelWeightPerGallonLbs)), 1);
  const wbRows = [
    [wbProfile.basicEmptyWeightLbs, wbProfile.basicEmptyWeightLbs, wbProfile.basicEmptyCgIn, ofpRound(wbProfile.basicEmptyWeightLbs * wbProfile.basicEmptyCgIn, 2), 133.7],
    [plan.crewWeightLb, '----', wbProfile.stations.cockpit.armIn, ofpRound(plan.crewWeightLb * wbProfile.stations.cockpit.armIn, 2), 160.7],
    [plan.passengerWeightLb, '----', wbProfile.stations.rearSeats.armIn, ofpRound(plan.passengerWeightLb * wbProfile.stations.rearSeats.armIn, 2), 187.8],
    [takeoffFuelLb, wbProfile.stations.fuel.weightLimitLbs, wbProfile.stations.fuel.armIn, ofpRound(takeoffFuelLb * wbProfile.stations.fuel.armIn, 2), 214.8],
    [plan.baggageWeightLb, wbProfile.stations.baggage.weightLimitLbs, wbProfile.stations.baggage.armIn, ofpRound(plan.baggageWeightLb * wbProfile.stations.baggage.armIn, 2), 241.8],
    ['----', '----', '------', wbProfile.gearRetractionMomentChangeInLb, 268.9]
  ];
  wbRows.forEach(([weight, maximum, arm, moment, top]) => {
    drawTop(page3, weight, 163.7, top, 10.5, { maxWidth: 52 });
    drawTop(page3, maximum, 227.7, top, 10.5, { maxWidth: 42 });
    drawTop(page3, arm, 277.4, top, 10.5, { maxWidth: 45 });
    drawTop(page3, moment, 334.6, top, 10.5, { maxWidth: 67 });
  });
  drawTop(page3, plan.takeoffWeightLb, 163.7, 295.9, 10.5, { maxWidth: 52 });
  drawTop(page3, wbProfile.maxTakeoffWeightLbs, 227.7, 295.9, 10.5, { maxWidth: 42 });
  drawTop(page3, 'TOTAL', 277.4, 295.9, 10.5, { fallback: '' });
  drawTop(page3, '=', 406.8, 295.9, 10.5, { fallback: '' });
  drawTop(page3, `${plan.takeoffCgIn} IN`, 424.6, 295.9, 10.5, { maxWidth: 72 });

  const graph = { x: 164, y: 166, w: 295, h: 310 };
  const plot = { x: 178, y: 185, w: 268, h: 282 };
  page3.drawRectangle({ x: graph.x, y: graph.y, width: graph.w, height: graph.h, borderColor: lightGrid, borderWidth: 1.2 });
  const minCg = 80;
  const maxCg = 93;
  const minWeight = 1400;
  const maxWeight = 2700;
  const graphX = cg => plot.x + ((cg - minCg) / (maxCg - minCg)) * plot.w;
  const graphY = weight => plot.y + ((weight - minWeight) / (maxWeight - minWeight)) * plot.h;
  for (let cg = minCg; cg <= maxCg; cg += 1) {
    const x = graphX(cg);
    page3.drawLine({ start: { x, y: plot.y }, end: { x, y: plot.y + plot.h }, thickness: cg % 2 === 0 ? 0.5 : 0.25, color: lightGrid });
    if (cg % 2 === 0) page3.drawText(String(cg), { x: x - 5, y: plot.y - 15, size: 6.5, font: sansBold, color: ink });
  }
  for (let weight = minWeight; weight <= 2600; weight += 100) {
    const y = graphY(weight);
    page3.drawLine({ start: { x: plot.x, y }, end: { x: plot.x + plot.w, y }, thickness: weight % 200 === 0 ? 0.5 : 0.25, color: lightGrid });
    if (weight % 200 === 0) page3.drawText(String(weight), { x: plot.x - 31, y: y - 2.5, size: 6.5, font: sansBold, color: ink });
  }
  const envelope = [
    ...wbProfile.forwardCgLimits.map(point => [point.cgIn, point.weightLbs]),
    ...[...wbProfile.aftCgLimits].reverse().map(point => [point.cgIn, point.weightLbs]),
    [wbProfile.forwardCgLimits[0].cgIn, wbProfile.forwardCgLimits[0].weightLbs]
  ];
  envelope.slice(0, -1).forEach((point, index) => {
    const next = envelope[index + 1];
    page3.drawLine({ start: { x: graphX(point[0]), y: graphY(point[1]) }, end: { x: graphX(next[0]), y: graphY(next[1]) }, thickness: 1.4, color: ink });
  });
  const zeroFuelMoment = (wbProfile.basicEmptyWeightLbs * wbProfile.basicEmptyCgIn)
    + (plan.crewWeightLb * wbProfile.stations.cockpit.armIn)
    + (plan.passengerWeightLb * wbProfile.stations.rearSeats.armIn)
    + (plan.baggageWeightLb * wbProfile.stations.baggage.armIn);
  const zeroFuelCg = plan.zeroFuelWeightLb > 0 ? zeroFuelMoment / plan.zeroFuelWeightLb : 0;
  const zfwX = graphX(zeroFuelCg);
  const zfwY = graphY(plan.zeroFuelWeightLb);
  const towX = graphX(plan.takeoffCgIn);
  const towY = graphY(plan.takeoffWeightLb);
  if (Number.isFinite(zfwX) && Number.isFinite(zfwY)) {
    page3.drawLine({ start: { x: zfwX, y: zfwY + 6 }, end: { x: zfwX + 6, y: zfwY }, thickness: 1, color: muted });
    page3.drawLine({ start: { x: zfwX + 6, y: zfwY }, end: { x: zfwX, y: zfwY - 6 }, thickness: 1, color: muted });
    page3.drawLine({ start: { x: zfwX, y: zfwY - 6 }, end: { x: zfwX - 6, y: zfwY }, thickness: 1, color: muted });
    page3.drawLine({ start: { x: zfwX - 6, y: zfwY }, end: { x: zfwX, y: zfwY + 6 }, thickness: 1, color: muted });
    page3.drawText('ZFM', { x: zfwX + 9, y: zfwY - 3, size: 6.5, font: sansBold, color: muted });
  }
  if (Number.isFinite(towX) && Number.isFinite(towY)) {
    page3.drawRectangle({ x: towX - 6, y: towY - 6, width: 12, height: 12, borderColor: green, borderWidth: 1.6 });
    page3.drawText('STRUCTURAL MTOM', { x: Math.max(plot.x + 120, towX - 92), y: Math.min(plot.y + plot.h - 8, towY + 9), size: 6.2, font: sansBold, color: ink });
  }
  page3.drawText('CG (in)', { x: graph.x + 135, y: graph.y - 14, size: 6.5, font: sansBold, color: ink });
  page3.drawText('Mass (lbs)', { x: graph.x - 24, y: graph.y + 126, size: 6.5, font: sansBold, color: ink, rotate: degrees(90) });
  pageFooter(page3, 3, 762.8);

  const pdf = Buffer.from(await pdfDoc.save());
  return withPreview ? { pages: previewPages, pdf: pdf.toString('base64'), title: 'Operational Flight Plan', filename: `${request.id}-OPERATIONAL-FLIGHT-PLAN.pdf` } : pdf;
}

async function createJourneyLogPacket(request) {
  const plan = normalizeOperationalFlightPlan(request.operationalFlightPlan, request);
  const doc = await PDFDocument.create(); doc.registerFontkit(fontkit);
  const courier = await doc.embedFont(fs.readFileSync(path.join(__dirname, 'cour.ttf')), { subset: true });
  const courierBold = await doc.embedFont(StandardFonts.CourierBold);
  const lines = journeyLogLines(request, plan);
  const pages = [];
  for (let offset = 0; offset < lines.length; offset += 48) {
    const page = doc.addPage([595.5, 842.25]);
    pages.push(capturePdfPage(page, { width: 595.5, height: 842.25, courier, courierBold }));
    lines.slice(offset, offset + 48).forEach((line, row) => {
      if (line) page.drawText(line, { x: 40, y: 794 - row * 15, size: 10.5, font: offset === 0 && row < 2 ? courierBold : courier, color: rgb(.08, .08, .08) });
    });
    page.drawText(`NGA JOURNEY LOG / ${request.id} / PAGE ${pages.length}`, { x: 40, y: 28, size: 9, font: courier, color: rgb(.3, .3, .3) });
  }
  return { pages, pdf: Buffer.from(await doc.save()).toString('base64'), title: 'Journey Log', filename: `${request.id}-JOURNEY-LOG.pdf` };
}

async function createSignedAgreementPdf(request, passenger) {
  const pdfDoc = await PDFDocument.create();
  const courier = await pdfDoc.embedFont(StandardFonts.Courier);
  const courierBold = await pdfDoc.embedFont(StandardFonts.CourierBold);
  const titleFont = await pdfDoc.embedFont(StandardFonts.HelveticaBold);
  const page = pdfDoc.addPage([595.28, 841.89]);
  const navy = rgb(3 / 255, 28 / 255, 69 / 255);
  const green = rgb(30 / 255, 97 / 255, 59 / 255);
  const paleGreen = rgb(234 / 255, 247 / 255, 239 / 255);
  const ink = rgb(17 / 255, 17 / 255, 17 / 255);
  const muted = rgb(82 / 255, 82 / 255, 82 / 255);
  const pageWidth = 595.28;
  const left = 48;
  const right = 547;
  let y = 790;
  const draw = (value, x, yPos, size, font = courier, color = ink, limit = 90) => page.drawText(reimbursementPdfText(value, limit), { x, y: yPos, size, font, color });
  const drawWrapped = (value, size = 8.7, indent = 0, color = muted) => {
    const words = String(value || '').split(/\s+/).filter(Boolean);
    const maxWidth = right - left - indent;
    let line = '';
    for (const word of words) {
      const next = line ? `${line} ${word}` : word;
      if (courier.widthOfTextAtSize(next, size) > maxWidth && line) {
        draw(line, left + indent, y, size, courier, color, 160);
        y -= size + 4;
        line = word;
      } else {
        line = next;
      }
    }
    if (line) {
      draw(line, left + indent, y, size, courier, color, 160);
      y -= size + 4;
    }
  };
  const detail = (label, value) => {
    draw(label.toUpperCase(), left, y, 8.3, courierBold, navy, 26);
    draw(value || 'Not provided', 202, y, 8.7, courier, ink, 62);
    y -= 18;
  };

  page.drawRectangle({ x: 0, y: 0, width: pageWidth, height: 841.89, color: rgb(1, 1, 1) });
  try {
    const logo = await pdfDoc.embedPng(fs.readFileSync(path.join(__dirname, 'public', 'nga-private-aviation-logo.png')));
    const scaled = logo.scaleToFit(120, 84);
    page.drawImage(logo, { x: 421, y: 742, width: scaled.width, height: scaled.height });
  } catch {
    draw('NGA PRIVATE AVIATION', 398, 775, 9, courierBold, navy, 28);
  }
  draw('PRIVATE FLIGHT', left, y, 11, courierBold, navy, 24);
  y -= 30;
  draw('FLIGHT AGREEMENT', left, y, 26, titleFont, navy, 32);
  y -= 25;
  draw(`REFERENCE ${request.id}`, left, y, 13, courierBold, navy, 34);
  y -= 28;
  page.drawRectangle({ x: left, y: y - 4, width: 202, height: 25, color: paleGreen, borderColor: green, borderWidth: 1 });
  draw('ELECTRONICALLY SIGNED', left + 10, y + 5, 10, courierBold, green, 28);
  y -= 30;
  page.drawLine({ start: { x: left, y }, end: { x: right, y }, thickness: 1.2, color: navy });
  y -= 24;

  draw('PASSENGER DETAILS', left, y, 11, courierBold, navy, 32);
  y -= 20;
  detail('Passenger', `${passenger.title || ''} ${passenger.name || 'Passenger'}`.trim());
  detail('Date of birth', passenger.dob || 'Not provided');
  detail('Passport country', passenger.passportCountry || 'Not provided');
  detail('Passport / ID', maskedPassport(passenger));
  y -= 4;
  draw('FLIGHT DETAILS', left, y, 11, courierBold, navy, 32);
  y -= 20;
  detail('Route', `${boardingPassAirportLabel(request.dep, request.depName)} to ${boardingPassAirportLabel(request.arr, request.arrName)}`);
  detail('Date', emailDate(request.requestDate));
  detail('Boarding', `${boardingPassBoardingTime(request.requestTime)} Local Time`);
  detail('Departure', `${formatBoardingPassTime(request.requestTime)} Local Time`);
  detail('Aircraft', PUBLIC_AIRCRAFT_TYPE);
  y -= 4;
  draw('AGREEMENT TERMS', left, y, 11, courierBold, navy, 32);
  y -= 19;
  const terms = [
    'Private operation. This is a private, non-commercial NCO flight. The flight remains subject to the Pilot-in-Command\'s final decision, weather, aircraft serviceability, passenger fitness, baggage loading, weight and balance, applicable rules, and operational limits.',
    'Pilot authority. The Pilot-in-Command has sole authority over the aircraft and may delay, change, cancel, or decline the flight for safety or operational reasons. All passengers must follow lawful pilot instructions.',
    'Safety and fitness. You must disclose any health, medication, alcohol, substance, or other condition that could affect safe flight before boarding. You must not board if unwell or impaired. There is no supplemental oxygen on board.',
    'Conduct and baggage. Disruptive conduct, dangerous goods, undeclared lithium batteries, weapons, explosives, flammable materials, or any item that may affect flight safety are not permitted. Baggage remains subject to pilot approval and aircraft loading limits.',
    'Payment and changes. A Reimbursement Statement may be issued after operational confirmation. Payment, cancellation, and refund arrangements remain subject to the information provided by operations for this booking.'
  ];
  for (const term of terms) {
    drawWrapped(term, 8.1, 8, muted);
    y -= 4;
  }
  y -= 2;
  page.drawRectangle({ x: left, y: y - 54, width: right - left, height: 58, color: paleGreen, borderColor: green, borderWidth: 1 });
  draw('ELECTRONIC ACKNOWLEDGEMENT', left + 10, y - 10, 9.5, courierBold, green, 38);
  draw(`SIGNED BY: ${passenger.agreementSignatureName || passenger.name || 'Passenger'}`, left + 10, y - 26, 8.7, courierBold, ink, 72);
  draw(`SIGNED AT: ${passenger.agreementSignedAt ? new Date(passenger.agreementSignedAt).toISOString().replace('T', ' ').replace('.000Z', ' UTC') : 'Not recorded'}`, left + 10, y - 40, 8.3, courier, ink, 75);
  draw(`AGREEMENT VERSION: ${passenger.agreementVersion || 'PRIVATE-FLIGHT-AGREEMENT-2026-06-24'}`, left + 10, y - 51, 7.5, courier, muted, 86);
  draw('PAGE 1/1', 490, 34, 9, courier, muted, 12);
  return Buffer.from(await pdfDoc.save());
}

app.get('/api/booking-ops/requests/:id/reimbursement-statement/pdf', requirePilotAccess, async (req, res, next) => {
  try {
  await bookingStoreReady;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  const pdf = await createReimbursementStatementPdf(request);
  res.setHeader('Content-Type', 'application/pdf');
  res.setHeader('Content-Disposition', `inline; filename="${request.id}-REIMBURSEMENT-STATEMENT.pdf"`);
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.send(pdf);
  } catch(error){ next(error); }
});

app.get('/api/booking-ops/requests/:id/operational-flight-plan', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  const operationalFlightPlan = normalizeOperationalFlightPlan(
    request.operationalFlightPlan || operationalFlightPlanDefaults(request),
    request
  );
  const releasePanel = operationalReleasePanelState(request);
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    request: { ...request, releasePanel },
    operationalFlightPlan,
    releasePanel,
    saved: Boolean(request.operationalFlightPlan)
  });
});

app.get('/api/booking-ops/requests/:id/operational-flight-plan/pdf', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  if (!request.operationalFlightPlan) return res.status(400).json({ error: 'SAVE THE OPERATIONAL FLIGHT PLAN DRAFT FIRST' });
  if(request.operationalFlightPlan.aircraftRegistration!=='OH-PMK')return res.status(422).json({error:'PDF calculation requires the verified OH-PMK profile. This imported aircraft has no verified NGA performance / mass-and-balance profile.'});
  try {
    const wantsPreview = req.get('Accept') === 'application/json';
    const pdf = await createOperationalFlightPlanPdf(request, wantsPreview);
    if (wantsPreview) {
      res.setHeader('Cache-Control', 'no-store');
      return res.json(pdf);
    }
    res.setHeader('Content-Type', 'application/pdf');
    res.setHeader('Content-Disposition', `inline; filename="${request.id}-OPERATIONAL-FLIGHT-PLAN.pdf"`);
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.send(pdf);
  } catch (error) {
    console.error('OFP PDF:', error.message);
    res.status(500).json({ error: 'OFP GENERATION FAILED. YOUR SAVED DRAFT IS UNCHANGED.' });
  }
});

app.get('/fonts/nga-courier.ttf', (req, res) => res.sendFile(path.join(__dirname, 'cour.ttf')));

app.get('/api/booking-ops/requests/:id/journey-log/pdf', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'FLIGHT NOT FOUND' });
  if (!request.operationalFlightPlan) return res.status(400).json({ error: 'SAVE THE FLIGHT DRAFT FIRST' });
  try {
    const packet = await createJourneyLogPacket(request);
    res.setHeader('Cache-Control', 'no-store');
    if (req.get('Accept') === 'application/json') return res.json(packet);
    res.setHeader('Content-Type', 'application/pdf');
    res.setHeader('Content-Disposition', `attachment; filename="${packet.filename}"`);
    res.send(Buffer.from(packet.pdf, 'base64'));
  } catch (error) {
    console.error('JOURNEY LOG:', error.message);
    res.status(500).json({ error: 'JOURNEY LOG GENERATION FAILED' });
  }
});

app.post('/api/booking-ops/requests/:id/release-checks/:check', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  if (!requireFlightCrew(req, res)) return;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  if (!request.operationalFlightPlan) return res.status(409).json({ error: 'SAVE THE OFP DRAFT BEFORE COMPLETING RELEASE CHECKS' });
  const check = String(req.params.check || '').trim();
  if (!OPERATIONAL_RELEASE_CHECK_KEYS.includes(check)) return res.status(400).json({ error: 'INVALID RELEASE CHECK' });
  const completed = req.body?.completed !== false && req.body?.completed !== 'false';
  const actor = pilotActor(req);
  const plan = normalizeOperationalFlightPlan(request.operationalFlightPlan, request);
  plan.releaseChecks = normalizeOperationalReleaseChecks(plan.releaseChecks);
  plan.releaseChecks[check] = completed
    ? { completed: true, completedAt: new Date().toISOString(), completedBy: actor }
    : { completed: false, completedAt: '', completedBy: '' };
  plan.releaseAccepted = false;
  request.operationalFlightPlan = normalizeOperationalFlightPlan(plan, request);
  await persistBookingRequest(request);
  await addBookingTimelineEvent(
    request.id,
    completed ? 'FLIGHT RELEASE CHECK' : 'FLIGHT RELEASE CHECK CLEARED',
    `${check.replace(/([A-Z])/g, ' $1').toUpperCase()} / ${completed ? 'CONFIRMED' : 'CLEARED'}`,
    actor
  );
  res.json({
    request: {
      ...request,
      bookingMessage: formatBookingMessage(request),
      releasePanel: operationalReleasePanelState(request)
    }
  });
});

app.post('/api/booking-ops/requests/:id/flight-release', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  if (req.pilotSession?.role !== 'COMMANDER') return res.status(403).json({ error: 'COMMANDER ACCESS REQUIRED FOR PIC RELEASE' });
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  if (!request.operationalFlightPlan) return res.status(409).json({ error: 'SAVE THE OFP DRAFT BEFORE PIC RELEASE' });
  const releaseState = operationalReleasePanelState(request);
  if (!releaseState.ready) return res.status(400).json({ error: `FLIGHT RELEASE BLOCKED: ${releaseState.blockers.join(' / ')}`, releasePanel: releaseState });
  const actor = pilotActor(req);
  const plan = normalizeOperationalFlightPlan(request.operationalFlightPlan, request);
  plan.commanderName = plan.commanderName || request.crew?.commander || req.pilotSession.name;
  plan.releaseName = req.pilotSession.name;
  plan.releaseAccepted = true;
  plan.releaseSnapshot = createOperationalReleaseSnapshot(plan, request, actor);
  request.operationalFlightPlan = normalizeOperationalFlightPlan(plan, request);
  await persistBookingRequest(request);
  await addBookingTimelineEvent(
    request.id,
    'PIC FLIGHT RELEASE',
    `${request.operationalFlightPlan.releaseSnapshot.releaseId} / ${request.operationalFlightPlan.departure}-${request.operationalFlightPlan.destination}`,
    actor
  );
  res.json({
    request: {
      ...request,
      bookingMessage: formatBookingMessage(request),
      releasePanel: operationalReleasePanelState(request)
    }
  });
});

app.post('/api/booking-ops/requests/:id/movements/:phase', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  if (!requireFlightCrew(req, res)) return;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });

  const phase = String(req.params.phase || '').trim().toLowerCase();
  const movementSteps = [
    { phase: 'out', field: 'actualOut', label: 'OUT' },
    { phase: 'off', field: 'actualOff', label: 'OFF' },
    { phase: 'on', field: 'actualOn', label: 'ON' },
    { phase: 'in', field: 'actualIn', label: 'IN' }
  ];
  const stepIndex = movementSteps.findIndex(item => item.phase === phase);
  if (stepIndex === -1) return res.status(400).json({ error: 'INVALID MOVEMENT PHASE' });

  const previousPlan = normalizeOperationalFlightPlan(
    request.operationalFlightPlan || operationalFlightPlanDefaults(request),
    request
  );
  const step = movementSteps[stepIndex];
  const previousTimestamp = previousPlan[step.field] || '';

  const manualTime = String(req.body?.localTime || '').trim();
  const manualUtc = req.body?.utcDateTime;
  const hasManualUtc = manualUtc !== undefined;
  const utcInstant = hasManualUtc ? parseMovementUtc(manualUtc) : null;
  if (hasManualUtc && !utcInstant) return res.status(400).json({ error: 'ENTER A VALID UTC DATE AND TIME (YYYY-MM-DD HH:MM)' });
  const timeZone = movementTimeZone(previousPlan, request, phase);
  const localDate = movementLocalDate(previousPlan, phase, timeZone);
  const timestampRecord = hasManualUtc ? movementTimestamp(utcInstant, timeZone) : manualTime
    ? manualMovementTimestamp(manualTime, localDate, timeZone, String(req.body?.occurrence || 'EARLIER').toUpperCase())
    : movementTimestamp(new Date(), timeZone);
  if (!timestampRecord) return res.status(400).json({ error: 'ENTER A VALID LOCAL TIME IN HH:MM FORMAT' });
  const orderError = movementOrderError(previousPlan, step.field, timestampRecord.instant);
  if (orderError) return res.status(400).json({ error: orderError });
  const timestamp = timestampRecord.value;
  const source = hasManualUtc ? 'MANUAL UTC DATE AND TIME' : manualTime ? 'MANUAL LOCAL TIME' : 'SERVER CLOCK';
  const flightPlan = normalizeOperationalFlightPlan({
    ...previousPlan,
    [step.field]: timestamp,
    [`${step.field}Iso`]: timestampRecord.instant
  }, request);
  request.operationalFlightPlan = flightPlan;
  await persistBookingRequest(request);
  await addBookingTimelineEvent(
    request.id,
    previousTimestamp ? 'MOVEMENT TIME CORRECTED' : 'MOVEMENT TIME RECORDED',
    `${step.label} ${previousTimestamp ? `${previousTimestamp} > ` : ''}${timestamp} / ${timestampRecord.instant} / ${source}`,
    pilotActor(req)
  );
  res.json({
    request: {
      ...request,
      bookingMessage: formatBookingMessage(request)
    },
    movement: {
      phase: step.label,
      timestamp,
      source,
      replaced: Boolean(previousTimestamp),
      previousTimestamp,
      instant: timestampRecord.instant,
      timeZone: timestampRecord.timeZone,
      localDate: timestampRecord.localDate,
      utcDate: timestampRecord.utcDate
    }
  });
});

app.get('/api/booking-ops/requests/:id/agreement/:passengerNumber/pdf', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  const passengerNumber = Number(req.params.passengerNumber);
  const passenger = getRequestPassengers(request).find(item => Number(item.number || 1) === passengerNumber);
  if (!passenger?.agreementSignedAt) return res.status(404).json({ error: 'SIGNED AGREEMENT NOT AVAILABLE' });
  const pdf = await createSignedAgreementPdf(request, passenger);
  res.setHeader('Content-Type', 'application/pdf');
  res.setHeader('Content-Disposition', `inline; filename="${request.id}-PAX${passenger.number || 1}-SIGNED-AGREEMENT.pdf"`);
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.send(pdf);
});

app.get('/api/booking-ops/requests/:id/pdf', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  const pdfDoc = await PDFDocument.create();
  const font = await pdfDoc.embedFont(StandardFonts.Courier);
  const bold = await pdfDoc.embedFont(StandardFonts.CourierBold);
  const page = pdfDoc.addPage([595.28, 841.89]);
  page.drawRectangle({ x: 0, y: 0, width: 595.28, height: 841.89, color: rgb(1, 1, 1) });
  page.drawText('PRIVATE FLIGHT OPERATIONS REQUEST', { x: 42, y: 795, size: 16, font: bold, color: rgb(0.04, 0.05, 0.12) });
  let y = 765;
  for (const line of formatBookingMessage(request).split('\n')) {
    page.drawText(line.slice(0, 90), { x: 42, y, size: 9.5, font: line.startsWith('PRIVATE') || line.startsWith('REF ') ? bold : font, color: rgb(0.08, 0.08, 0.08) });
    y -= 13;
    if (y < 45) break;
  }
  const pdf = Buffer.from(await pdfDoc.save());
  res.setHeader('Content-Type', 'application/pdf');
  res.setHeader('Content-Disposition', `inline; filename="${request.id}-OPERATIONS-REQUEST.pdf"`);
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.send(pdf);
});

app.post('/api/booking-ops/requests/:id/time-proposal', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  if (!requireOperationsControl(req, res)) return;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  const date = normalizeBookingText(req.body?.date, 20);
  const time = normalizeBookingText(req.body?.time, 16);
  const note = normalizeBookingText(req.body?.note, 300);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return res.status(400).json({ error: 'VALID PROPOSED DATE REQUIRED' });
  if (!/^\d{1,2}:\d{2}$/.test(time)) return res.status(400).json({ error: 'VALID PROPOSED TIME REQUIRED' });
  request.timeProposal = {
    token: createTimeProposalToken(),
    date,
    time,
    note,
    originalDate: request.requestDate || '',
    originalTime: request.requestTime || '',
    responseStatus: 'PENDING',
    responseMessage: '',
    proposedAt: new Date().toISOString(),
    respondedAt: ''
  };
  await persistBookingRequest(request);
  await addBookingTimelineEvent(request.id, 'NEW DEPARTURE TIME PROPOSED', `${proposedTimeLabel(request.timeProposal)}${note ? ` / ${note}` : ''}`, pilotActor(req));
  res.json({
    request: {
      ...request,
      bookingMessage: formatBookingMessage(request)
    }
  });
  void notifyBookerOfTimeProposal(request)
    .then(count => {
      if (count) return addBookingTimelineEvent(request.id, 'TIME PROPOSAL EMAIL', `Departure time proposal sent to ${count} passenger email${count === 1 ? '' : 's'}.`);
      return null;
    })
    .catch(err => console.error('TIME PROPOSAL EMAIL:', err.message));
});

app.patch('/api/booking-ops/requests/:id', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  const hasFlightPlanUpdate = Boolean(body.operationalFlightPlan && typeof body.operationalFlightPlan === 'object');
  const operationsFields = [
    'paymentStatus',
    'pilotDecision',
    'crew',
    'additionalEmailContacts',
    'itinerary',
    'reimbursementStatement'
  ];
  const hasOperationsUpdate = operationsFields.some(field => Object.prototype.hasOwnProperty.call(body, field));
  if (hasFlightPlanUpdate && !requireFlightCrew(req, res)) return;
  if (hasOperationsUpdate && !requireOperationsControl(req, res)) return;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  const actor = pilotActor(req);

  const paymentStatus = String(req.body?.paymentStatus || '').trim().toUpperCase();
  const pilotDecision = String(req.body?.pilotDecision || '').trim().toUpperCase();
  const wasApproved = request.pilotDecision === 'APPROVED' && request.status === 'CONFIRMED';

  if (pilotDecision === 'APPROVED' && !request.reimbursementStatement) {
    return res.status(400).json({ error: 'SAVE THE REIMBURSEMENT STATEMENT BEFORE CONFIRMING THIS FLIGHT' });
  }

  if (paymentStatus) {
    const allowedPayments = new Set(['UNPAID', 'DEPOSIT PAID', 'PAID', 'REFUNDED']);
    if (!allowedPayments.has(paymentStatus)) return res.status(400).json({ error: 'INVALID PAYMENT STATUS' });
    request.paymentStatus = paymentStatus;
    await addBookingTimelineEvent(request.id, 'PAYMENT STATUS', paymentStatus, actor);
  }

  if (pilotDecision) {
    const allowedDecisions = new Set(['PENDING', 'APPROVED', 'NEEDS INFO', 'DECLINED']);
    if (!allowedDecisions.has(pilotDecision)) return res.status(400).json({ error: 'INVALID PILOT DECISION' });
    request.pilotDecision = pilotDecision;
    if (pilotDecision === 'APPROVED') {
      request.status = 'CONFIRMED';
      ensureAgreementTokens(request);
      ensureReimbursementStatementToken(request);
    }
    if (pilotDecision === 'NEEDS INFO') request.status = 'NEEDS INFO';
    if (pilotDecision === 'DECLINED') request.status = 'DECLINED';
    if (pilotDecision === 'PENDING') request.status = 'REQUESTED';
    await addBookingTimelineEvent(request.id, 'PILOT DECISION', pilotDecision, actor);
  }

  const timelineNote = normalizeBookingText(req.body?.timelineNote, 300);
  if (timelineNote) await addBookingTimelineEvent(request.id, 'OPS NOTE', timelineNote, actor);
  if (req.body?.crew && typeof req.body.crew === 'object') {
    const allowedCrew = new Set(['ANTONI GARCIA', 'SAUL GARCIA', 'UNASSIGNED', 'NONE']);
    const commander = normalizeBookingText(req.body.crew.commander, 40).toUpperCase();
    const secondary = normalizeBookingText(req.body.crew.secondary, 40).toUpperCase();
    if (!allowedCrew.has(commander) || !allowedCrew.has(secondary) || commander === 'NONE') {
      return res.status(400).json({ error: 'INVALID CREW ASSIGNMENT' });
    }
    request.crew = { commander, secondary };
    await addBookingTimelineEvent(request.id, 'CREW ASSIGNMENT', `CMD ${commander} / SIC ${secondary}`, actor);
  }
  if (Object.prototype.hasOwnProperty.call(req.body || {}, 'additionalEmailContacts')) {
    request.additionalEmailContacts = normalizeAdditionalEmailContacts(req.body.additionalEmailContacts);
    await addBookingTimelineEvent(
      request.id,
      'EMAIL CONTACTS UPDATED',
      request.additionalEmailContacts.length ? request.additionalEmailContacts.join(', ') : 'Additional contacts cleared.',
      actor
    );
  }
  if (req.body?.itinerary && typeof req.body.itinerary === 'object') {
    const itineraryUpdate = normalizeBookingItineraryUpdate(req.body.itinerary, request.tripType || 'ONE_WAY');
    if (itineraryUpdate.error) return res.status(400).json({ error: itineraryUpdate.error });
    const itineraryNote = applyBookingItineraryUpdate(request, itineraryUpdate);
    request.bookingCorrectedAt = new Date().toISOString();
    await addBookingTimelineEvent(request.id, 'ITINERARY CORRECTED', itineraryNote, actor);
  }
  if (req.body?.reimbursementStatement && typeof req.body.reimbursementStatement === 'object') {
    const statement = normalizeReimbursementStatement(req.body.reimbursementStatement);
    if (statement) {
      request.reimbursementStatement = statement;
      ensureReimbursementStatementToken(request);
      await addBookingTimelineEvent(request.id, 'REIMBURSEMENT STATEMENT SAVED', 'Statement draft updated in Pilot Ops.', actor);
    }
  }
  if (req.body?.operationalFlightPlan && typeof req.body.operationalFlightPlan === 'object') {
    const previousPlan = request.operationalFlightPlan
      ? normalizeOperationalFlightPlan(request.operationalFlightPlan, request)
      : null;
    let flightPlan = normalizeOperationalFlightPlan(req.body.operationalFlightPlan, request);
    if (flightPlan) {
      const planningChanged = Boolean(previousPlan
        && operationalPlanDependencyFingerprint(previousPlan) !== operationalPlanDependencyFingerprint(flightPlan));
      const performanceInputsChanged = Boolean(previousPlan
        && operationalPerformanceDependencyFingerprint(previousPlan) !== operationalPerformanceDependencyFingerprint(flightPlan));
      if (planningChanged) {
        flightPlan.releaseAccepted = false;
        flightPlan.releaseSnapshot = null;
        flightPlan.releaseChecks = normalizeOperationalReleaseChecks({});
        if (performanceInputsChanged && !operationalPerformanceSnapshotMatchesPlan(flightPlan)) flightPlan.performanceSnapshot = null;
        flightPlan = normalizeOperationalFlightPlan(flightPlan, request);
      }
      const briefingComplete = flightPlan.notamReviewAccepted && flightPlan.airspaceReviewAccepted;
      const briefingWasComplete = previousPlan?.notamReviewAccepted && previousPlan?.airspaceReviewAccepted;
      flightPlan.briefingReviewedAt = briefingComplete
        ? (briefingWasComplete ? previousPlan.briefingReviewedAt : new Date().toISOString())
        : '';
      if (flightPlan.releaseAccepted) {
        const releaseState = operationalReleasePanelState({ ...request, operationalFlightPlan: flightPlan });
        if (req.pilotSession?.role !== 'COMMANDER') {
          return res.status(403).json({ error: 'COMMANDER ACCESS REQUIRED TO RELEASE AN OFP', releasePanel: releaseState });
        }
        if (!releaseState.ready) {
          return res.status(400).json({ error: `OFP RELEASE BLOCKED: ${releaseState.blockers.join(' / ')}`, releasePanel: releaseState });
        }
      }
      const wasReleased = Boolean(previousPlan?.releaseAccepted);
      if (flightPlan.releaseAccepted && !wasReleased) {
        flightPlan.releaseSnapshot = createOperationalReleaseSnapshot(flightPlan, request, actor);
        await addBookingTimelineEvent(
          request.id,
          'OFP RELEASE SNAPSHOT',
          `${flightPlan.releaseSnapshot.releaseId} / ${flightPlan.departure}-${flightPlan.destination} / TOW ${flightPlan.takeoffWeightLb}LB / BLOCK ${flightPlan.blockFuelGal}USG`,
          actor
        );
      } else if (!planningChanged) {
        flightPlan.releaseSnapshot = previousPlan?.releaseSnapshot || null;
      }
      request.operationalFlightPlan = flightPlan;
      if (request.manualFlight) {
        request.dep = flightPlan.departure;
        request.arr = flightPlan.destination;
        request.depName = flightPlan.departure || 'MANUAL DEPARTURE';
        request.arrName = flightPlan.destination || 'MANUAL DESTINATION';
        request.route = flightPlan.departure && flightPlan.destination
          ? `${flightPlan.departure}-${flightPlan.destination}`
          : 'MANUAL OFP';
        request.flightTitle = request.route === 'MANUAL OFP' ? 'PILOT MANUAL FLIGHT FILE' : `PILOT OFP ${request.route}`;
        request.requestDate = flightPlan.dateUtc || request.requestDate;
        request.requestTime = flightPlan.scheduledOutLocal || request.requestTime;
        request.estimatedFlightMinutes = flightPlan.estimatedEnrouteMinutes || 0;
      }
      await addBookingTimelineEvent(
        request.id,
        flightPlan.releaseAccepted ? 'OFP RELEASE ACKNOWLEDGED' : wasReleased || planningChanged ? 'OFP RELEASE CHECKS CLEARED' : 'OFP DRAFT SAVED',
        `${flightPlan.departure}-${flightPlan.destination} / ${flightPlan.calculationStatus}${planningChanged ? ' / PLANNING INPUT CHANGED' : ''}`,
        actor
      );
    }
  }
  await persistBookingRequest(request);
  const releasePanel = operationalReleasePanelState(request);

  res.json({
    request: {
      ...request,
      bookingMessage: formatBookingMessage(request),
      releasePanel
    },
    releasePanel
  });
  if (pilotDecision === 'APPROVED' && !wasApproved && !request.confirmationEmailSentAt) {
    void deliverApprovalNotification(request);
  }
});

app.post('/api/booking-ops/requests/:id/management-request', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  if (!requireOperationsControl(req, res)) return;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  const managementRequest = request.managementRequest;
  if (!managementRequest || managementRequest.status !== 'PENDING') return res.status(409).json({ error: 'NO PENDING PASSENGER MANAGEMENT REQUEST' });
  const decision = String(req.body?.decision || '').trim().toUpperCase();
  if (!['APPLY', 'DECLINE'].includes(decision)) return res.status(400).json({ error: 'SELECT APPLY OR DECLINE' });
  const passenger = getRequestPassengers(request).find(item => Number(item.number || 1) === Number(managementRequest.passengerNumber || 1)) || getRequestPassengers(request)[0];
  const isCancellation = managementRequest.type === 'CANCELLATION';

  if (decision === 'APPLY') {
    if (isCancellation) {
      request.status = 'CANCELLED';
      request.pilotDecision = 'CANCELLED';
      request.cancelledAt = new Date().toISOString();
    } else if (managementRequest.requested) {
      applyManagementPatch(request, passenger, managementRequest.requested);
    }
    managementRequest.status = 'APPLIED';
  } else {
    managementRequest.status = 'DECLINED';
  }
  managementRequest.resolvedAt = new Date().toISOString();
  managementRequest.resolvedBy = 'FLIGHT OPERATIONS';
  await persistBookingRequest(request);
  const outcome = decision === 'APPLY' ? (isCancellation ? 'CANCELLATION CONFIRMED' : 'CHANGE APPLIED') : 'REQUEST DECLINED';
  await addBookingTimelineEvent(request.id, 'MANAGEMENT REQUEST DECISION', `${outcome} / ${managementRequest.type}`);

  const recipient = normalizeBookingEmail(managementRequest.submittedBy || passenger?.email);
  if (recipient) {
    const emailHtml = privateFlightEmailHtml({
      status: outcome,
      reference: request.id,
      greeting: emailPassengerName(passenger),
      intro: isCancellation && decision === 'APPLY'
        ? 'Operations has confirmed the cancellation of this flight request.'
        : decision === 'APPLY'
          ? 'Operations has reviewed and applied your requested booking changes.'
          : 'Operations reviewed the request but could not apply it to the current flight file.',
      details: [
        ['Route', `${boardingPassAirportLabel(request.dep, request.depName)} to ${boardingPassAirportLabel(request.arr, request.arrName)}`],
        ['Date', emailDate(request.requestDate)],
        ['Departure', `${formatBoardingPassTime(request.requestTime)} Local Time`],
        ['Request', managementRequest.type],
        ['Outcome', outcome]
      ],
      closing: ['Best regards,', 'NGA Private Aviation Team', 'info.ngaprivateaviation@gmail.com']
    });
    void sendBookingEmail({
      to: recipient,
      subject: `${outcome} / ${request.id}`,
      text: `${outcome}\nReference: ${request.id}\nRoute: ${request.depName || request.dep} to ${request.arrName || request.arr}\n\nNGA Private Aviation Team`,
      html: emailHtml
    }).catch(error => console.error('MANAGEMENT DECISION EMAIL:', error.message));
  }

  res.json({ request: { ...request, bookingMessage: formatBookingMessage(request) } });
});

app.delete('/api/booking-ops/requests/:id', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  if (!requireOperationsControl(req, res)) return;
  const requestId = String(req.params.id || '').trim().toUpperCase();
  const index = bookingRequests.findIndex(item => item.id === requestId);
  if (index === -1) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  bookingRequests.splice(index, 1);
  bookingTimeline.delete(requestId);
  await removeBookingRequest(requestId);
  res.json({ ok: true, id: requestId });
});

app.get('/api/booking-ops/requests/:id/timeline', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const requestId = String(req.params.id || '').trim().toUpperCase();
  res.json({ events: bookingTimeline.get(requestId) || [] });
});

app.get('/api/booking-ops/requests/:id/wallet-pass/:passengerNumber', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  if (!isBoardingPassReady(request)) {
    return res.status(409).json({ error: 'PILOT APPROVAL REQUIRED BEFORE WALLET PASS GENERATION' });
  }
  const passengerNumber = Number(req.params.passengerNumber);
  const passengers = getRequestPassengers(request);
  const passenger = passengers.find(item => Number(item.number) === passengerNumber);
  if (!passenger) return res.status(404).json({ error: 'PASSENGER NOT FOUND' });

  try {
    const { buffer } = await createWalletPass(request, passenger);
    await addBookingTimelineEvent(request.id, 'APPLE WALLET PASS GENERATED', `Passenger ${passenger.number || 1}`);
    res.setHeader('Content-Type', 'application/vnd.apple.pkpass');
    res.setHeader('Content-Disposition', `attachment; filename="${request.id}-PAX${passenger.number || 1}.pkpass"`);
    res.setHeader('Cache-Control', 'no-store');
    res.send(buffer);
  } catch (err) {
    console.error('WALLET PASS:', err.message);
    res.status(err.code === 'WALLET_NOT_CONFIGURED' ? 503 : 500).json({ error: err.message || 'WALLET PASS GENERATION FAILED' });
  }
});

app.post('/api/booking-ops/requests/:id/boarding-pass/:passengerNumber/link', requirePilotAccess, async (req, res) => {
  await bookingStoreReady;
  if (!requireOperationsControl(req, res)) return;
  const request = bookingRequests.find(item => item.id === String(req.params.id || '').trim().toUpperCase());
  if (!request) return res.status(404).json({ error: 'BOOKING REQUEST NOT FOUND' });
  if (!isBoardingPassReady(request)) {
    return res.status(409).json({ error: 'PILOT APPROVAL REQUIRED BEFORE ISSUING A BOARDING PASS' });
  }
  const passengerNumber = Number(req.params.passengerNumber);
  const passengers = getRequestPassengers(request);
  const passenger = passengers.find(item => Number(item.number) === passengerNumber);
  if (!passenger) return res.status(404).json({ error: 'PASSENGER NOT FOUND' });

  if (!passenger.boardingPassToken) {
    passenger.boardingPassToken = createBoardingPassToken();
    request.passengers = passengers;
    await persistBookingRequest(request);
    await addBookingTimelineEvent(request.id, 'WEB BOARDING PASS ISSUED', `Passenger ${passenger.number || 1}`);
  }

  res.json({
    url: `/private-flight-information-pass/${encodeURIComponent(request.id)}/${passenger.boardingPassToken}`,
    passenger: passenger.number || 1
  });
});

app.get('/api/boarding-passes/:token', async (req, res) => {
  await bookingStoreReady;
  const token = String(req.params.token || '').trim();
  const request = bookingRequests.find(item => getRequestPassengers(item).some(passenger => passenger.boardingPassToken === token));
  if (!request || !isBoardingPassReady(request)) return res.status(404).json({ error: 'BOARDING PASS NOT AVAILABLE' });
  const passenger = getRequestPassengers(request).find(item => item.boardingPassToken === token);
  if (!passenger) return res.status(404).json({ error: 'BOARDING PASS NOT AVAILABLE' });
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({ pass: publicBoardingPassView(request, passenger) });
});

app.get('/api/pass-check/:token', async (req, res) => {
  await bookingStoreReady;
  const token = String(req.params.token || '').trim();
  const request = bookingRequests.find(item => getRequestPassengers(item).some(passenger => passenger.boardingPassToken === token));
  if (!request || !isBoardingPassReady(request)) return res.status(404).json({ error: 'PASS NOT VALID' });
  const passenger = getRequestPassengers(request).find(item => item.boardingPassToken === token);
  if (!passenger) return res.status(404).json({ error: 'PASS NOT VALID' });
  const pass = publicBoardingPassView(request, passenger);
  res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
  res.json({
    verification: {
      status: pass.status,
      statusTone: pass.statusTone,
      reference: pass.reference,
      passenger: pass.passenger,
      route: `${pass.from} to ${pass.to}`,
      date: pass.date,
      boardingTime: pass.boardingTime,
      seat: pass.seat,
      baggage: pass.baggage,
      gate: pass.gate
    }
  });
});

app.get('/api/boarding-passes/:token/calendar.ics', async (req, res) => {
  await bookingStoreReady;
  const token = String(req.params.token || '').trim();
  const request = bookingRequests.find(item => getRequestPassengers(item).some(passenger => passenger.boardingPassToken === token));
  if (!request || !isBoardingPassReady(request)) return res.status(404).end();
  const passenger = getRequestPassengers(request).find(item => item.boardingPassToken === token);
  const calendar = passenger ? buildBoardingPassCalendar(request, passenger) : null;
  if (!calendar) return res.status(400).json({ error: 'FLIGHT DATE AND TIME REQUIRED' });
  res.setHeader('Content-Type', 'text/calendar; charset=utf-8');
  res.setHeader('Content-Disposition', `attachment; filename="${request.id}-PAX${passenger.number || 1}.ics"`);
  res.setHeader('Cache-Control', 'no-store');
  res.send(calendar);
});

app.get('/api/boarding-passes/:token/qr', async (req, res) => {
  await bookingStoreReady;
  const token = String(req.params.token || '').trim();
  const request = bookingRequests.find(item => getRequestPassengers(item).some(passenger => passenger.boardingPassToken === token));
  if (!request || !isBoardingPassReady(request)) return res.status(404).end();
  const passenger = getRequestPassengers(request).find(item => item.boardingPassToken === token);
  if (!passenger) return res.status(404).end();

  try {
    const QRCode = (await import('qrcode')).default;
    const passUrl = `${PUBLIC_SITE_URL}/pass-check/${encodeURIComponent(token)}`;
    const svg = await QRCode.toString(passUrl, {
      type: 'svg',
      margin: 1,
      color: { dark: '#ffffff', light: '#16125e' }
    });
    res.setHeader('Content-Type', 'image/svg+xml; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.send(svg);
  } catch (err) {
    console.error('BOARDING PASS QR:', err.message);
    res.status(500).end();
  }
});

app.post('/api/booking-requests', async (req, res) => {
  await bookingStoreReady;
  const flight = costShareFlights.find(item => item.id === String(req.body?.flightId || ''));
  const [depAirport, arrAirport] = await Promise.all([
    getBookingAirport(req.body?.dep || flight?.dep),
    getBookingAirport(req.body?.arr || flight?.arr)
  ]);
  if (!depAirport || !arrAirport) return res.status(400).json({ error: 'VALID DEPARTURE AND DESTINATION REQUIRED' });

  const seats = normalizeBookingSeats(req.body?.seats);
  const view = flight ? publicFlightView(flight) : null;
  if (view && view.seatsAvailable > 0 && seats > view.seatsAvailable) {
    return res.status(400).json({ error: `ONLY ${view.seatsAvailable} SEAT(S) AVAILABLE` });
  }

  const submittedPassengers = Array.isArray(req.body?.passengers) ? req.body.passengers : [];
  const passengers = submittedPassengers.length ? submittedPassengers.slice(0, seats).map((passenger, index) => ({
    number: index + 1,
    title: normalizeBookingText(passenger?.title, 8).toUpperCase(),
    name: normalizeBookingText(passenger?.name, 60),
    email: normalizeBookingEmail(passenger?.email),
    phone: normalizeBookingText(passenger?.phone, 40),
    dob: normalizeBookingText(passenger?.dob, 20),
    weightKg: normalizeBookingText(passenger?.weightKg, 8),
    passportCountry: normalizeBookingText(passenger?.passportCountry, 40),
    nationalId: normalizeBookingText(passenger?.nationalId, 60),
    boardingPassToken: createBoardingPassToken(),
    agreementToken: createAgreementToken(),
    managementToken: createBookingManagementToken()
  })) : [{
    number: 1,
    title: normalizeBookingText(req.body?.title, 8).toUpperCase(),
    name: normalizeBookingText(req.body?.name, 60),
    email: normalizeBookingEmail(req.body?.email),
    phone: normalizeBookingText(req.body?.phone, 40),
    dob: normalizeBookingText(req.body?.dob, 20),
    weightKg: normalizeBookingText(req.body?.weightKg, 8),
    passportCountry: normalizeBookingText(req.body?.passportCountry, 40),
    nationalId: normalizeBookingText(req.body?.nationalId, 60),
    boardingPassToken: createBoardingPassToken(),
    agreementToken: createAgreementToken(),
    managementToken: createBookingManagementToken()
  }];

  while (passengers.length < seats) {
    passengers.push({ number: passengers.length + 1, title: '', name: '', email: '', phone: '', dob: '', weightKg: '', passportCountry: '', nationalId: '', boardingPassToken: createBoardingPassToken(), agreementToken: createAgreementToken(), managementToken: createBookingManagementToken() });
  }

  const leadPassenger = passengers[0] || {};
  const name = leadPassenger.name;
  const email = leadPassenger.email;
  const phone = leadPassenger.phone;
  const message = normalizeBookingText(req.body?.message, 180);
  const requestDate = normalizeBookingText(req.body?.requestDate, 20);
  const requestTime = normalizeBookingText(req.body?.requestTime, 16);
  const tripType = req.body?.tripType === 'ROUNDTRIP' ? 'ROUNDTRIP' : 'ONE_WAY';
  const itineraryUpdate = normalizeBookingItineraryUpdate(req.body, tripType);
  if (itineraryUpdate.error) return res.status(400).json({ error: itineraryUpdate.error });
  const returnDate = tripType === 'ROUNDTRIP' ? normalizeBookingText(req.body?.returnDate, 20) : '';
  const returnTime = tripType === 'ROUNDTRIP' ? normalizeBookingText(req.body?.returnTime, 16) : '';
  const returnPlan = tripType === 'ROUNDTRIP' ? normalizeBookingText(req.body?.returnPlan, 60) : '';
  const dob = leadPassenger.dob;
  const weightKg = leadPassenger.weightKg;
  const nationalId = leadPassenger.nationalId;
  const emergencyName = normalizeBookingText(req.body?.emergencyName, 60);
  const emergencyPhone = normalizeBookingText(req.body?.emergencyPhone, 40);
  const carryOnBags = normalizeBookingText(req.body?.carryOnBags, 8);
  const baggageWeightKg = normalizeBookingText(req.body?.baggageWeightKg, 8);
  const bagType = normalizeBookingText(req.body?.bagType, 60);
  const powerBanks = normalizeBookingText(req.body?.powerBanks, 8);
  const seatPreference = normalizeBookingText(req.body?.seatPreference, 40);
  const extras = Array.isArray(req.body?.extras)
    ? req.body.extras.map(item => normalizeBookingText(item, 40)).filter(Boolean).join(' / ')
    : normalizeBookingText(req.body?.extras, 160);
  const extrasNotesInput = normalizeBookingText(req.body?.extrasNotes, 140);
  const alcoholPreferences = normalizeBookingText(req.body?.alcoholPreferences, 260);
  const extrasNotes = [extrasNotesInput, alcoholPreferences].filter(Boolean).join(' / ');
  const isHankoRoute = depAirport.icao === 'EFHN' || arrAirport.icao === 'EFHN';
  const regattaProfile = isHankoRoute ? normalizeBookingText(req.body?.regattaProfile, 40) : '';
  const regattaArrival = isHankoRoute ? normalizeBookingText(req.body?.regattaArrival, 40) : '';
  const regattaTransfer = isHankoRoute ? normalizeBookingText(req.body?.regattaTransfer, 60) : '';
  const regattaGear = isHankoRoute ? normalizeBookingText(req.body?.regattaGear, 40) : '';
  const regattaNotes = isHankoRoute ? normalizeBookingText(req.body?.regattaNotes, 140) : '';
  const medicalStatus = normalizeBookingText(req.body?.medicalStatus, 80);
  const substancesStatus = normalizeBookingText(req.body?.substancesStatus, 80);
  const flightPurpose = normalizeBookingText(req.body?.flightPurpose, 40);
  const scheduleFlexibility = normalizeBookingText(req.body?.scheduleFlexibility, 60);
  const contractAccepted = req.body?.contractAccepted === true || req.body?.contractAccepted === 'true';

  if (!name || !email || !email.includes('@')) {
    return res.status(400).json({ error: 'LEAD PASSENGER NAME AND VALID EMAIL REQUIRED' });
  }

  const missingPassenger = passengers.find(passenger => (
    !['MR', 'MS', 'MX', 'DR'].includes(passenger.title) ||
    !passenger.name ||
    !passenger.email ||
    !passenger.email.includes('@') ||
    !passenger.phone ||
    !passenger.dob ||
    !passenger.weightKg ||
    !passenger.passportCountry ||
    !passenger.nationalId
  ));
  if (missingPassenger) {
    return res.status(400).json({ error: `PASSENGER ${missingPassenger.number} DETAILS INCOMPLETE` });
  }

  if (!requestDate || !requestTime || !weightKg) {
    return res.status(400).json({ error: 'DATE, ETD, AND WEIGHT REQUIRED' });
  }

  if (tripType === 'ROUNDTRIP' && (!returnDate || !returnTime)) {
    return res.status(400).json({ error: 'RETURN DATE AND TIME REQUIRED FOR ROUNDTRIP' });
  }

  if (carryOnBags === 'YES' && (!baggageWeightKg || baggageWeightKg === 'N/A')) {
    return res.status(400).json({ error: 'BAGGAGE WEIGHT REQUIRED WHEN BAGS ARE YES' });
  }

  if (!contractAccepted) {
    return res.status(400).json({ error: 'CONTRACT AGREEMENT MUST BE ACCEPTED' });
  }
  const priceEstimate = estimateBookingPrice(depAirport, arrAirport, seats, itineraryUpdate.tripType);

  const request = {
    id: nextBookingReference(depAirport.icao, arrAirport.icao),
    flightId: flight?.id || `NG-RQ-${Date.now().toString().slice(-5)}`,
    flightTitle: flight?.title || itineraryUpdate.flightTitle,
    route: `${depAirport.icao}-${arrAirport.icao}`,
    dep: depAirport.icao,
    arr: arrAirport.icao,
    depName: depAirport.name,
    arrName: arrAirport.name,
    aircraft: flight?.aircraft || `${AIRCRAFT_PROFILE.registration} / ${AIRCRAFT_PROFILE.type}`,
    costPerSeatEur: flight?.costPerSeatEur || priceEstimate.perPassengerEur,
    estimatedTotalEur: flight?.costPerSeatEur ? flight.costPerSeatEur * seats : priceEstimate.totalEur,
    priceNote: flight?.costPerSeatEur ? 'PUBLISHED SHARED-COST FLIGHT' : priceEstimate.note,
    requestDate,
    requestTime,
    tripType: itineraryUpdate.tripType,
    flightExperience: itineraryUpdate.flightExperience,
    scenicVariant: itineraryUpdate.scenicVariant,
    estimatedFlightMinutes: itineraryUpdate.estimatedFlightMinutes,
    returnDate: itineraryUpdate.flightExperience ? '' : returnDate,
    returnTime: itineraryUpdate.flightExperience ? '' : returnTime,
    returnPlan: itineraryUpdate.flightExperience ? '' : returnPlan,
    seats,
    passengers,
    name,
    email,
    phone,
    dob,
    weightKg,
    nationalId,
    emergencyName,
    emergencyPhone,
    carryOnBags,
    baggageWeightKg,
    bagType,
    powerBanks,
    seatPreference,
    extras,
    extrasNotes,
    regattaProfile,
    regattaArrival,
    regattaTransfer,
    regattaGear,
    regattaNotes,
    medicalStatus,
    substancesStatus,
    flightPurpose,
    scheduleFlexibility,
    contractAccepted,
    signatureProcessedAt: new Date().toISOString(),
    pilotDecision: 'PENDING',
    paymentStatus: 'UNPAID',
    message,
    status: !view || view.seatsAvailable > 0 ? 'REQUESTED' : 'WAITLIST',
    createdAt: new Date().toISOString()
  };

  bookingRequests.push(request);
  await persistBookingRequest(request);
  await addBookingTimelineEvent(request.id, 'REQUEST RECEIVED', 'Booker submitted request.');

  res.status(201).json({
    request: {
      id: request.id,
      status: request.status,
      pilotDecision: request.pilotDecision
    },
    confirmationText: 'REQUEST RECEIVED. PILOT CONFIRMATION REQUIRED BEFORE ANY FLIGHT IS BOOKED.'
  });
  void deliverBookingNotifications(request);
});

app.get('/api/airport-runways', async (req, res) => {
  try {
    const icao = normalizeIcao(req.query.icao);
    if (!icao) {
      res.setHeader('Content-Type', 'application/json; charset=utf-8');
      res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
      return res.json([]);
    }

    const runways = await getAirportRunways(icao);

    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.json(runways);
  } catch (err) {
    console.error(err);
    res.status(500).json([]);
  }
});

app.get('/api/booking-ops/navigation-search', requirePilotAccess, async (req, res) => {
  try {
    const query = normalizeBookingText(req.query.q, 40);
    if (query.length < 2) return res.json({
      source: 'REFERENCE DATA / PILOT VERIFICATION REQUIRED',
      results: []
    });
    const results = await searchNavigationReference(query);
    res.setHeader('Cache-Control', 'private, max-age=300');
    res.json({
      source: 'OURAIRPORTS REFERENCE / NOT A CERTIFIED NAVIGATION DATABASE',
      reminder: 'Verify all waypoints, procedures, frequencies, and effective dates against the current AIP and approved navigation source.',
      results
    });
  } catch (err) {
    console.error('NAVIGATION SEARCH:', err.message);
    res.status(500).json({ error: 'NAVIGATION REFERENCE SEARCH UNAVAILABLE', results: [] });
  }
});

app.get('/api/booking-ops/weather-radar', requirePilotAccess, async (req, res) => {
  try {
    const data = await radarWeather();
    res.setHeader('Cache-Control', 'private, max-age=120');
    res.json(data);
  } catch (error) {
    console.error('WEATHER RADAR:', error.message);
    res.status(503).json({ error:'LIVE WEATHER RADAR TEMPORARILY UNAVAILABLE' });
  }
});

app.get('/api/booking-ops/airport-catalogue', requirePilotAccess, async (req,res) => {
  try {
    const airports=(await loadAirportDatabase()).filter(a=>a.type!=='closed').map(a=>({icao:a.icao,name:a.name,city:a.municipality,lat:a.lat,lon:a.lon,elevationFt:a.elevationFt}));
    res.setHeader('Cache-Control','private, max-age=900');res.json({airports});
  } catch {res.status(503).json({error:'Airport catalogue temporarily unavailable.'});}
});

app.get('/api/booking-ops/airport-reference', requirePilotAccess, async (req,res) => {
  const icao=String(req.query.icao||'').trim().toUpperCase();
  if(!/^[A-Z]{4}$/.test(icao))return res.status(400).json({error:'Enter a four-letter ICAO code.'});
  res.setHeader('Cache-Control','no-store');
  try {
    if(req.query.section==='fuel')return res.json(await airportSources.fuelFor(icao));
    const [airport,runways,directory,fuel]=await Promise.all([findAirportByIcao(icao),getAirportRunways(icao),airportSources.directoryFor(icao),airportSources.fuelFor(icao)]);
    if(!airport && !directory?.page && !directory?.comMhz?.length && !fuel.prices.length)return res.status(404).json({error:'Airport not found in the reference catalogues.'});
    res.json({icao,airport:airport?{name:airport.name,city:airport.municipality,lat:airport.lat,lon:airport.lon,elevationFt:airport.elevationFt}:null,runways,directory,fuel});
  } catch (error) {
    console.error('AIRPORT REFERENCE:',error.message);
    res.status(503).json({error:'Airport reference temporarily unavailable.'});
  }
});

app.get('/api/booking-ops/weather-report', requirePilotAccess, async (req, res) => {
  const icao = String(req.query.icao || '').trim().toUpperCase();
  const product = String(req.query.product || 'summary');
  if (!/^[A-Z]{4}$/.test(icao) || !['metar','taf','summary'].includes(product)) return res.status(400).json({error:'Use a four-letter ICAO and METAR, TAF or summary.'});
  const started = Date.now();
  const [reports, efhvLocal, efnuLocal] = await Promise.all([
    Promise.all((product === 'summary' ? ['metar','taf'] : [product]).map(type => stationWeather.get(type, icao))),
    icao==='EFHV' && product==='summary' ? efhvWeather() : null,
    icao==='EFNU' && product==='summary' ? airportSources.efnu() : null
  ]);
  const metar = reports.find(report => report.product === 'metar');
  const raw = metar?.raw || '';
  const observation = getMetarObservationData(raw);
  res.setHeader('Cache-Control', 'no-store');
  res.status(reports.every(report => report.status === 'error') ? 503 : 200).json({
    icao, product, reports, efhvLocal, efnuLocal, requestedAt:new Date(started).toISOString(), elapsedMs:Date.now()-started,
    observation:raw ? {...observation, wind:parseWindDetailed(raw), visibilityM:parseVisibility(raw),
      ceilingFt:parseMetarCeilingFt(raw), oatC:parseTemperatureC(raw), dewpointC:parseDewpointC(raw),
      qnhHpa:parseQnhHpa(raw), category:getMetarFlightCategory(raw)} : null
  });
});

app.get('/api/booking-ops/weather', requirePilotAccess, async (req, res) => {
  try {
    const depInput = parseIcaoQuery(req.query.dep, true);
    const arrInput = parseIcaoQuery(req.query.arr, true);
    const altnInput = parseIcaoQuery(req.query.altn);
    if (!depInput.valid || !arrInput.valid || !altnInput.valid) {
      return res.status(400).json({
        error: 'USE EXACTLY FOUR LETTERS FOR EACH ICAO AIRPORT CODE'
      });
    }
    const dep = depInput.value;
    const arr = arrInput.value;
    const altn = altnInput.value;
    const reportOption = (name, fallback = true) => req.query[name] === undefined ? fallback : parseBoolean(req.query[name]);

    const [depWx, arrWx, altnWx, depAirport, arrAirport, altnAirport, depWinds, arrWinds, efhvLocal, efnuLocal] = await Promise.all([
      getAirportWeather(dep),
      getAirportWeather(arr),
      altn ? getAirportWeather(altn) : null,
      findAirportByIcao(dep),
      findAirportByIcao(arr),
      altn ? findAirportByIcao(altn) : null,
      reportOption('includeWindsAloft', false) ? getWindsAloftForAirport(dep) : null,
      reportOption('includeWindsAloft', false) ? getWindsAloftForAirport(arr) : null,
      [dep,arr,altn].includes('EFHV') ? efhvWeather() : null,
      [dep,arr,altn].includes('EFNU') ? airportSources.efnu() : null
    ]);

    const summarize = (icao, airport, wx) => {
      if (!icao || !wx) return null;
      const metar = wx.metar && wx.metar !== 'NOT AVAILABLE' ? wx.metar : '';
      const elevationFt = Number.isFinite(airport?.elevationFt) ? Math.round(airport.elevationFt) : null;
      const oatC = parseTemperatureC(metar);
      const qnhHpa = parseQnhHpa(metar);
      const ceilingFt = parseMetarCeilingFt(metar);
      const observation = getMetarObservationData(metar);
      return {
        icao,
        name: airport?.name || icao,
        elevationFt,
        mode: wx.mode,
        metar: wx.metar,
        taf: wx.taf,
        metarSource: wx.metarSource,
        tafSource: wx.tafSource,
        metarFallback: wx.metarFallback,
        tafFallback: wx.tafFallback,
        metarDistanceNm: wx.metarDistanceNm,
        tafDistanceNm: wx.tafDistanceNm,
        wind: parseWindDetailed(metar),
        visibilityM: parseVisibility(metar),
        visibilityText: currentMetarConditions(metar).match(/(?:^|\s)(CAVOK|[PM]?(?:\d+\s+)?\d+(?:\/\d+)?SM)\b/)?.[1] || null,
        ceilingFt,
        flightCategory: getMetarFlightCategory(metar),
        dewpointC: parseDewpointC(metar),
        metarObservedAt: observation.observedAt,
        metarAgeMinutes: observation.ageMinutes,
        oatC,
        qnhHpa,
        densityAltitudeFt: computeDensityAltitudeFt(elevationFt, oatC, qnhHpa)
      };
    };

    const needsAlternate = arrivalNeedsAlternate(arrWx);
    // Alternate selection is a pilot decision. Do not block every weather
    // refresh on a serial search across another dozen reporting stations.
    const suggestedAlternate = null;
    const dispatchData = buildDispatchData({
      dep,
      arr,
      altn,
      flight: req.query.flight || '',
      route: req.query.route || `${dep}-${arr}`,
      includeDepMetar: reportOption('includeDepMetar'),
      includeDepTaf: reportOption('includeDepTaf'),
      includeArrMetar: reportOption('includeArrMetar'),
      includeArrTaf: reportOption('includeArrTaf'),
      includeAltnMetar: Boolean(altn) && reportOption('includeAltnMetar'),
      includeAltnTaf: Boolean(altn) && reportOption('includeAltnTaf'),
      includeWindsAloft: reportOption('includeWindsAloft')
    }, depWx, arrWx, altnWx, { dep: depWinds, arr: arrWinds });

    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.json({
      generatedAt: new Date().toISOString(),
      route: { dep, arr, altn },
      departure: summarize(dep, depAirport, depWx),
      arrival: summarize(arr, arrAirport, arrWx),
      alternate: summarize(altn, altnAirport, altnWx),
      efhvLocal, efnuLocal,
      windsAloft: { departure: depWinds, arrival: arrWinds },
      reportText: buildDispatchText(dispatchData),
      operational: {
        remarks: generateAutoRemark(dispatchData),
        arrivalNeedsAlternate: needsAlternate,
        suggestedAlternate
      }
    });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'EFB WEATHER DATA UNAVAILABLE' });
  }
});

app.get('/api/dispatch-pdf', async (req, res) => {
  try {
    const dep = normalizeIcao(req.query.dep);
    const arr = normalizeIcao(req.query.arr);
    const altn = normalizeIcao(req.query.altn);
    const includeWindsAloft = parseBoolean(req.query.includeWindsAloft);

    const [depWx, arrWx, altnWx, depWinds, arrWinds] = await Promise.all([
      dep ? getAirportWeather(dep) : null,
      arr ? getAirportWeather(arr) : null,
      altn ? getAirportWeather(altn) : null,
      includeWindsAloft && dep ? getWindsAloftForAirport(dep) : null,
      includeWindsAloft && arr ? getWindsAloftForAirport(arr) : null
    ]);

    const windsAloft = includeWindsAloft ? { dep: depWinds, arr: arrWinds } : null;
    const data = buildDispatchData(req.query, depWx, arrWx, altnWx, windsAloft);
    const pages = req.query.preview === '1' ? [] : null;
    const pdf = await dispatchToPdfBuffer(data, pages, {getMetarFlightCategory, generateAutoRemark, hasAnyWindsLine, buildWindsLine});
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    if (pages) return res.json({pageWidth:595.28, pageHeight:841.89, pages, pdf:pdf.toString('base64')});

    res.setHeader('Content-Type', 'application/pdf');
    res.setHeader('Content-Disposition', 'attachment; filename="ACARS_DISPATCH_REPORT.pdf"');
    res.send(pdf);
  } catch (err) {
    console.error(err);
    res.status(500).send('ERROR');
  }
});

app.get('/api/dispatch-text', async (req, res) => {
  try {
    const dep = normalizeIcao(req.query.dep);
    const arr = normalizeIcao(req.query.arr);
    const altn = normalizeIcao(req.query.altn);
    const includeWindsAloft = parseBoolean(req.query.includeWindsAloft);

    const [depWx, arrWx, altnWx, depWinds, arrWinds] = await Promise.all([
      dep ? getAirportWeather(dep) : null,
      arr ? getAirportWeather(arr) : null,
      altn ? getAirportWeather(altn) : null,
      includeWindsAloft && dep ? getWindsAloftForAirport(dep) : null,
      includeWindsAloft && arr ? getWindsAloftForAirport(arr) : null
    ]);

    const windsAloft = includeWindsAloft ? { dep: depWinds, arr: arrWinds } : null;
    const data = buildDispatchData(req.query, depWx, arrWx, altnWx, windsAloft);
    const reportText = buildDispatchText(data);

    res.setHeader('Content-Type', 'text/plain; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.send(reportText);
  } catch (err) {
    console.error(err);
    res.status(500).send('FAILED TO BUILD REPORT');
  }
});

app.get('/api/dispatch-status', async (req, res) => {
  try {
    const dep = normalizeIcao(req.query.dep);
    const arr = normalizeIcao(req.query.arr);
    const altn = normalizeIcao(req.query.altn);

    const includeDepMetar = parseBoolean(req.query.includeDepMetar);
    const includeDepTaf = parseBoolean(req.query.includeDepTaf);
    const includeArrMetar = parseBoolean(req.query.includeArrMetar);
    const includeArrTaf = parseBoolean(req.query.includeArrTaf);
    const includeAltnMetar = parseBoolean(req.query.includeAltnMetar);
    const includeAltnTaf = parseBoolean(req.query.includeAltnTaf);

    const [depWx, arrWx, altnWx] = await Promise.all([
      dep ? getAirportWeather(dep) : null,
      arr ? getAirportWeather(arr) : null,
      altn ? getAirportWeather(altn) : null
    ]);

    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.json({
      dep: summarizeAirportStatus(depWx, dep, includeDepMetar, includeDepTaf),
      arr: summarizeAirportStatus(arrWx, arr, includeArrMetar, includeArrTaf),
      altn: summarizeAirportStatus(altnWx, altn, includeAltnMetar, includeAltnTaf)
    });
  } catch (err) {
    console.error(err);
    res.status(500).json({
      dep: { airport: '', mode: 'NO DATA', label: '' },
      arr: { airport: '', mode: 'NO DATA', label: '' },
      altn: { airport: '', mode: 'NO DATA', label: '' }
    });
  }
});

app.get('/api/dispatch-advice', async (req, res) => {
  try {
    const arr = normalizeIcao(req.query.arr);
    const altn = normalizeIcao(req.query.altn);

    const arrWx = arr ? await getAirportWeather(arr) : null;
    const needsAlternate = arrivalNeedsAlternate(arrWx);
    const suggestedAlternate = needsAlternate ? await getSuggestedAlternate(arr, altn) : null;

    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.json({
      arrivalNeedsAlternate: needsAlternate,
      suggestedAlternate
    });
  } catch (err) {
    console.error(err);
    res.status(500).json({
      arrivalNeedsAlternate: false,
      suggestedAlternate: null
    });
  }
});

app.get('/api/performance', async (req, res) => {
  try {
    const data = await buildPerformanceData(req.query);

    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.json(data);
  } catch (err) {
    console.error(err);
    res.status(500).json({
      aircraft: AIRCRAFT_PROFILE,
      takeoff: {
        runwayAndWeather: {
          apt: { icao: '', name: '' },
          wind: null,
          rwy: '',
          hwXw: { headwindKt: null, crosswindKt: null },
          toraFt: null,
          oatC: null,
          hdgDeg: null,
          qnhIn: null,
          qnhHpa: null,
          elevFt: null,
          rwyCond: '',
          densityAltFt: null,
          rwySlopePct: null,
          widthFt: null,
          surface: ''
        },
        inputs: {
          weightLbs: AIRCRAFT_PROFILE.maxTakeoffWeightLbs,
          flaps: AIRCRAFT_PROFILE.takeoff.defaultFlaps,
          powerSetting: AIRCRAFT_PROFILE.takeoff.powerSetting,
          ac: AIRCRAFT_PROFILE.takeoff.ac
        },
        outputs: {
          vrKias: null,
          vyKias: null,
          vxKias: null,
          accelCheckFt: null,
          rwyLimitFt: null,
          limitCode: AIRCRAFT_PROFILE.takeoff.limitCode,
          takeoffDistanceRequiredFt: null,
          distance50FtFt: null,
          rotatePitch: AIRCRAFT_PROFILE.takeoff.rotatePitch,
          xwindLimitKt: AIRCRAFT_PROFILE.takeoff.xwindLimitKt
        },
        messages: ['NONE']
      },
      landing: {
        airportAndWeather: {
          apt: { icao: '', name: '' },
          wind: null,
          rwy: '',
          hwXw: { headwindKt: null, crosswindKt: null },
          ldaFt: null,
          oatC: null,
          hdgDeg: null,
          qnhIn: null,
          qnhHpa: null,
          elevFt: null,
          rwyCond: '',
          densityAltFt: null,
          rwySlopePct: null,
          widthFt: null,
          surface: ''
        },
        inputs: {
          landingWeightLbs: AIRCRAFT_PROFILE.maxLandingWeightLbs,
          flaps: AIRCRAFT_PROFILE.landing.defaultFlaps,
          approachSpeedKias: null,
          ac: AIRCRAFT_PROFILE.landing.ac
        },
        outputs: {
          vrefKias: null,
          finalApproachSpeedKias: null,
          landingDistanceRequiredFt: null,
          distance50FtFt: null,
          rwyLimitFt: null,
          limitCode: AIRCRAFT_PROFILE.landing.limitCode,
          braking: AIRCRAFT_PROFILE.landing.braking
        },
        goAround: {
          goAroundPower: AIRCRAFT_PROFILE.landing.goAroundPower,
          flapsUpSpeedKias: null
        }
      }
    });
  }
});

app.listen(PORT, localLedger?'127.0.0.1':undefined, async () => {
  console.log(`Server running on port ${PORT}`);
  try {
    await loadAirportDatabase();
    await loadRunwayDatabase();
  } catch (err) {
    console.warn('Airport/runway DB warm-up failed:', err.message);
  }
});
