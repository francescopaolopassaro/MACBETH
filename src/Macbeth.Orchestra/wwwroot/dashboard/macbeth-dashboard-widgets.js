/*!
 * MACBETH · libreria dashboard (widget KPI, grafici, contenitore, viste dati)
 * Vanilla JS, nessuna dipendenza esterna.
 */
(function (root) {
  'use strict';

  var COLORS = { success: '#10b981', warning: '#f59e0b', error: '#ef4444', info: '#3b82f6', neutral: '#64748b' };
  var PALETTE = ['#3b82f6', '#14b8a6', '#8b5cf6', '#f59e0b', '#10b981', '#ef4444', '#6366f1'];
  var GLYPHS = { success: '\u2713', warning: '!', error: '\u2715', info: 'i', neutral: '\u2022' };
  var SVGNS = 'http://www.w3.org/2000/svg';
  // Numeri all'inglese se la pagina si dichiara in inglese, altrimenti all'italiana.
  var EN = typeof document !== 'undefined' && /^en/i.test(document.documentElement.lang || '');
  var LOCALE = EN ? 'en-US' : 'it-IT', POINT = EN ? '.' : ',';
  // Icone Material Design, viewBox 24x24.
  var ICONS = {
    addcircle: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm5 11h-4v4h-2v-4H7v-2h4V7h2v4h4v2z\"/>",
    analytics: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M19 3H5c-1.1 0-2 .9-2 2v14c0 1.1.9 2 2 2h14c1.1 0 2-.9 2-2V5c0-1.1-.9-2-2-2zM9 17H7v-5h2v5zm4 0h-2v-3h2v3zm0-5h-2v-2h2v2zm4 5h-2V7h2v10z\"/>",
    apartment: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><path d=\"M17,11V3H7v4H3v14h8v-4h2v4h8V11H17z M7,19H5v-2h2V19z M7,15H5v-2h2V15z M7,11H5V9h2V11z M11,15H9v-2h2V15z M11,11H9V9h2 V11z M11,7H9V5h2V7z M15,15h-2v-2h2V15z M15,11h-2V9h2V11z M15,7h-2V5h2V7z M19,19h-2v-2h2V19z M19,15h-2v-2h2V15z\"/></g>",
    api: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/><path d=\"M14,12l-2,2l-2-2l2-2L14,12z M12,6l2.12,2.12l2.5-2.5L12,1L7.38,5.62l2.5,2.5L12,6z M6,12l2.12-2.12l-2.5-2.5L1,12 l4.62,4.62l2.5-2.5L6,12z M18,12l-2.12,2.12l2.5,2.5L23,12l-4.62-4.62l-2.5,2.5L18,12z M12,18l-2.12-2.12l-2.5,2.5L12,23l4.62-4.62 l-2.5-2.5L12,18z\"/></g>",
    arrowdownward: "<path d=\"M0 0h24v24H0V0z\" fill=\"none\"/><path d=\"M20 12l-1.41-1.41L13 16.17V4h-2v12.17l-5.58-5.59L4 12l8 8 8-8z\"/>",
    arrowupward: "<path d=\"M0 0h24v24H0V0z\" fill=\"none\"/><path d=\"M4 12l1.41 1.41L11 7.83V20h2V7.83l5.58 5.59L20 12l-8-8-8 8z\"/>",
    article: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M19 3H5c-1.1 0-2 .9-2 2v14c0 1.1.9 2 2 2h14c1.1 0 2-.9 2-2V5c0-1.1-.9-2-2-2zm-5 14H7v-2h7v2zm3-4H7v-2h10v2zm0-4H7V7h10v2z\"/>",
    assignment: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M19 3h-4.18C14.4 1.84 13.3 1 12 1c-1.3 0-2.4.84-2.82 2H5c-1.1 0-2 .9-2 2v14c0 1.1.9 2 2 2h14c1.1 0 2-.9 2-2V5c0-1.1-.9-2-2-2zm-7 0c.55 0 1 .45 1 1s-.45 1-1 1-1-.45-1-1 .45-1 1-1zm2 14H7v-2h7v2zm3-4H7v-2h10v2zm0-4H7V7h10v2z\"/>",
    attachmoney: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M11.8 10.9c-2.27-.59-3-1.2-3-2.15 0-1.09 1.01-1.85 2.7-1.85 1.78 0 2.44.85 2.5 2.1h2.21c-.07-1.72-1.12-3.3-3.21-3.81V3h-3v2.16c-1.94.42-3.5 1.68-3.5 3.61 0 2.31 1.91 3.46 4.7 4.13 2.5.6 3 1.48 3 2.41 0 .69-.49 1.79-2.7 1.79-2.06 0-2.87-.92-2.98-2.1h-2.2c.12 2.19 1.76 3.42 3.68 3.83V21h3v-2.15c1.95-.37 3.5-1.5 3.5-3.55 0-2.84-2.43-3.81-4.7-4.4z\"/>",
    backup: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M19.35 10.04C18.67 6.59 15.64 4 12 4 9.11 4 6.6 5.64 5.35 8.04 2.34 8.36 0 10.91 0 14c0 3.31 2.69 6 6 6h13c2.76 0 5-2.24 5-5 0-2.64-2.05-4.78-4.65-4.96zM14 13v4h-4v-4H7l5-5 5 5h-3z\"/>",
    ballot: "<rect fill=\"none\" fill-rule=\"evenodd\" height=\"24\" width=\"24\"/><path d=\"M13,9.5h5v-2h-5V9.5z M13,16.5h5v-2h-5V16.5z M19,21H5c-1.1,0-2-0.9-2-2V5 c0-1.1,0.9-2,2-2h14c1.1,0,2,0.9,2,2v14C21,20.1,20.1,21,19,21z M6,11h5V6H6V11z M7,7h3v3H7V7z M6,18h5v-5H6V18z M7,14h3v3H7V14z\" fill-rule=\"evenodd\"/>",
    bolt: "<path d=\"M11 21h-1l1-7H7.5c-.58 0-.57-.32-.38-.66.19-.34.05-.08.07-.12C8.48 10.94 10.42 7.54 13 3h1l-1 7h3.5c.49 0 .56.33.47.51l-.07.15C12.96 17.55 11 21 11 21z\"/>",
    bugreport: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M20 8h-2.81c-.45-.78-1.07-1.45-1.82-1.96L17 4.41 15.59 3l-2.17 2.17C12.96 5.06 12.49 5 12 5c-.49 0-.96.06-1.41.17L8.41 3 7 4.41l1.62 1.63C7.88 6.55 7.26 7.22 6.81 8H4v2h2.09c-.05.33-.09.66-.09 1v1H4v2h2v1c0 .34.04.67.09 1H4v2h2.81c1.04 1.79 2.97 3 5.19 3s4.15-1.21 5.19-3H20v-2h-2.09c.05-.33.09-.66.09-1v-1h2v-2h-2v-1c0-.34-.04-.67-.09-1H20V8zm-6 8h-4v-2h4v2zm0-4h-4v-2h4v2z\"/>",
    build: "<path clip-rule=\"evenodd\" d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M22.7 19l-9.1-9.1c.9-2.3.4-5-1.5-6.9-2-2-5-2.4-7.4-1.3L9 6 6 9 1.6 4.7C.4 7.1.9 10.1 2.9 12.1c1.9 1.9 4.6 2.4 6.9 1.5l9.1 9.1c.4.4 1 .4 1.4 0l2.3-2.3c.5-.4.5-1.1.1-1.4z\"/>",
    business: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 7V3H2v18h20V7H12zM6 19H4v-2h2v2zm0-4H4v-2h2v2zm0-4H4V9h2v2zm0-4H4V5h2v2zm4 12H8v-2h2v2zm0-4H8v-2h2v2zm0-4H8V9h2v2zm0-4H8V5h2v2zm10 12h-8v-2h2v-2h-2v-2h2v-2h-2V9h8v10zm-2-8h-2v2h2v-2zm0 4h-2v2h2v-2z\"/>",
    calendartoday: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M20 3h-1V1h-2v2H7V1H5v2H4c-1.1 0-2 .9-2 2v16c0 1.1.9 2 2 2h16c1.1 0 2-.9 2-2V5c0-1.1-.9-2-2-2zm0 18H4V8h16v13z\"/>",
    chat: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M20 2H4c-1.1 0-1.99.9-1.99 2L2 22l4-4h14c1.1 0 2-.9 2-2V4c0-1.1-.9-2-2-2zM6 9h12v2H6V9zm8 5H6v-2h8v2zm4-6H6V6h12v2z\"/>",
    checkcircle: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm-2 15-5-5 1.41-1.41L10 14.17l7.59-7.59L19 8l-9 9z\"/>",
    cloud: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M19.35 10.04C18.67 6.59 15.64 4 12 4 9.11 4 6.6 5.64 5.35 8.04 2.34 8.36 0 10.91 0 14c0 3.31 2.69 6 6 6h13c2.76 0 5-2.24 5-5 0-2.64-2.05-4.78-4.65-4.96z\"/>",
    clouddone: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M19.35 10.04C18.67 6.59 15.64 4 12 4 9.11 4 6.6 5.64 5.35 8.04 2.34 8.36 0 10.91 0 14c0 3.31 2.69 6 6 6h13c2.76 0 5-2.24 5-5 0-2.64-2.05-4.78-4.65-4.96zM10 17l-3.5-3.5 1.41-1.41L10 14.17 15.18 9l1.41 1.41L10 17z\"/>",
    copresent: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><g><g><path d=\"M21,3H3C1.9,3,1,3.9,1,5v8h2V5h18v16c1.1,0,2-0.9,2-2V5C23,3.9,22.1,3,21,3z\"/></g><g><circle cx=\"9\" cy=\"10\" r=\"4\"/></g><g><path d=\"M15.39,16.56C13.71,15.7,11.53,15,9,15c-2.53,0-4.71,0.7-6.39,1.56C1.61,17.07,1,18.1,1,19.22V22h16v-2.78 C17,18.1,16.39,17.07,15.39,16.56z\"/></g></g></g>",
    construction: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><g><rect height=\"8.48\" transform=\"matrix(0.7071 -0.7071 0.7071 0.7071 -6.8717 17.6255)\" width=\"3\" x=\"16.34\" y=\"12.87\"/><path d=\"M17.5,10c1.93,0,3.5-1.57,3.5-3.5c0-0.58-0.16-1.12-0.41-1.6l-2.7,2.7L16.4,6.11l2.7-2.7C18.62,3.16,18.08,3,17.5,3 C15.57,3,14,4.57,14,6.5c0,0.41,0.08,0.8,0.21,1.16l-1.85,1.85l-1.78-1.78l0.71-0.71L9.88,5.61L12,3.49 c-1.17-1.17-3.07-1.17-4.24,0L4.22,7.03l1.41,1.41H2.81L2.1,9.15l3.54,3.54l0.71-0.71V9.15l1.41,1.41l0.71-0.71l1.78,1.78 l-7.41,7.41l2.12,2.12L16.34,9.79C16.7,9.92,17.09,10,17.5,10z\"/></g></g>",
    cottage: "<rect fill=\"none\" height=\"24\" width=\"24\"/><path d=\"M12,3L6,7.58V6H4v3.11L1,11.4l1.21,1.59L4,11.62V21h7v-6h2v6h7v-9.38l1.79,1.36L23,11.4L12,3z M10,1c0,1.66-1.34,3-3,3 C6.45,4,6,4.45,6,5H4c0-1.66,1.34-3,3-3c0.55,0,1-0.45,1-1H10z\"/>",
    dashboard: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M3 13h8V3H3v10zm0 8h8v-6H3v6zm10 0h8V11h-8v10zm0-18v6h8V3h-8z\"/>",
    description: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M14 2H6c-1.1 0-1.99.9-1.99 2L4 20c0 1.1.89 2 1.99 2H18c1.1 0 2-.9 2-2V8l-6-6zm2 16H8v-2h8v2zm0-4H8v-2h8v2zm-3-5V3.5L18.5 9H13z\"/>",
    domain: "<g><path d=\"M0,0h24v24H0V0z\" fill=\"none\"/><path d=\"M12,7V3H2v18h20V7H12z M6,19H4v-2h2V19z M6,15H4v-2h2V15z M6,11H4V9h2V11z M6,7H4V5h2V7z M10,19H8v-2h2V19z M10,15H8v-2h2 V15z M10,11H8V9h2V11z M10,7H8V5h2V7z M20,19h-8v-2h2v-2h-2v-2h2v-2h-2V9h8V19z M18,11h-2v2h2V11z M18,15h-2v2h2V15z\"/></g>",
    draw: "<rect fill=\"none\" height=\"24\" width=\"24\"/><path d=\"M18.85,10.39l1.06-1.06c0.78-0.78,0.78-2.05,0-2.83L18.5,5.09c-0.78-0.78-2.05-0.78-2.83,0l-1.06,1.06L18.85,10.39z M13.19,7.56L4,16.76V21h4.24l9.19-9.19L13.19,7.56z M19,17.5c0,2.19-2.54,3.5-5,3.5c-0.55,0-1-0.45-1-1s0.45-1,1-1 c1.54,0,3-0.73,3-1.5c0-0.47-0.48-0.87-1.23-1.2l1.48-1.48C18.32,15.45,19,16.29,19,17.5z M4.58,13.35C3.61,12.79,3,12.06,3,11 c0-1.8,1.89-2.63,3.56-3.36C7.59,7.18,9,6.56,9,6c0-0.41-0.78-1-2-1C5.74,5,5.2,5.61,5.17,5.64C4.82,6.05,4.19,6.1,3.77,5.76 C3.36,5.42,3.28,4.81,3.62,4.38C3.73,4.24,4.76,3,7,3c2.24,0,4,1.32,4,3c0,1.87-1.93,2.72-3.64,3.47C6.42,9.88,5,10.5,5,11 c0,0.31,0.43,0.6,1.07,0.86L4.58,13.35z\"/>",
    email: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M20 4H4c-1.1 0-1.99.9-1.99 2L2 18c0 1.1.9 2 2 2h16c1.1 0 2-.9 2-2V6c0-1.1-.9-2-2-2zm0 4l-8 5-8-5V6l8 5 8-5v2z\"/>",
    engineering: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><g><path d=\"M9,15c-2.67,0-8,1.34-8,4v2h16v-2C17,16.34,11.67,15,9,15z\"/><path d=\"M22.1,6.84c0.01-0.11,0.02-0.22,0.02-0.34c0-0.12-0.01-0.23-0.03-0.34l0.74-0.58c0.07-0.05,0.08-0.15,0.04-0.22l-0.7-1.21 c-0.04-0.08-0.14-0.1-0.21-0.08L21.1,4.42c-0.18-0.14-0.38-0.25-0.59-0.34l-0.13-0.93C20.36,3.06,20.29,3,20.2,3h-1.4 c-0.09,0-0.16,0.06-0.17,0.15L18.5,4.08c-0.21,0.09-0.41,0.21-0.59,0.34l-0.87-0.35c-0.08-0.03-0.17,0-0.21,0.08l-0.7,1.21 c-0.04,0.08-0.03,0.17,0.04,0.22l0.74,0.58c-0.02,0.11-0.03,0.23-0.03,0.34c0,0.11,0.01,0.23,0.03,0.34l-0.74,0.58 c-0.07,0.05-0.08,0.15-0.04,0.22l0.7,1.21c0.04,0.08,0.14,0.1,0.21,0.08l0.87-0.35c0.18,0.14,0.38,0.25,0.59,0.34l0.13,0.93 C18.64,9.94,18.71,10,18.8,10h1.4c0.09,0,0.16-0.06,0.17-0.15l0.13-0.93c0.21-0.09,0.41-0.21,0.59-0.34l0.87,0.35 c0.08,0.03,0.17,0,0.21-0.08l0.7-1.21c0.04-0.08,0.03-0.17-0.04-0.22L22.1,6.84z M19.5,7.75c-0.69,0-1.25-0.56-1.25-1.25 s0.56-1.25,1.25-1.25s1.25,0.56,1.25,1.25S20.19,7.75,19.5,7.75z\"/><path d=\"M19.92,11.68l-0.5-0.87c-0.03-0.06-0.1-0.08-0.15-0.06l-0.62,0.25c-0.13-0.1-0.27-0.18-0.42-0.24l-0.09-0.66 C18.12,10.04,18.06,10,18,10h-1c-0.06,0-0.11,0.04-0.12,0.11l-0.09,0.66c-0.15,0.06-0.29,0.15-0.42,0.24l-0.62-0.25 c-0.06-0.02-0.12,0-0.15,0.06l-0.5,0.87c-0.03,0.06-0.02,0.12,0.03,0.16l0.53,0.41c-0.01,0.08-0.02,0.16-0.02,0.24 c0,0.08,0.01,0.17,0.02,0.24l-0.53,0.41c-0.05,0.04-0.06,0.11-0.03,0.16l0.5,0.87c0.03,0.06,0.1,0.08,0.15,0.06l0.62-0.25 c0.13,0.1,0.27,0.18,0.42,0.24l0.09,0.66C16.89,14.96,16.94,15,17,15h1c0.06,0,0.12-0.04,0.12-0.11l0.09-0.66 c0.15-0.06,0.29-0.15,0.42-0.24l0.62,0.25c0.06,0.02,0.12,0,0.15-0.06l0.5-0.87c0.03-0.06,0.02-0.12-0.03-0.16l-0.52-0.41 c0.01-0.08,0.02-0.16,0.02-0.24c0-0.08-0.01-0.17-0.02-0.24l0.53-0.41C19.93,11.81,19.94,11.74,19.92,11.68z M17.5,13.33 c-0.46,0-0.83-0.38-0.83-0.83c0-0.46,0.38-0.83,0.83-0.83s0.83,0.38,0.83,0.83C18.33,12.96,17.96,13.33,17.5,13.33z\"/><path d=\"M4.74,9h8.53c0.27,0,0.49-0.22,0.49-0.49V8.49c0-0.27-0.22-0.49-0.49-0.49H13c0-1.48-0.81-2.75-2-3.45V5.5 C11,5.78,10.78,6,10.5,6S10,5.78,10,5.5V4.14C9.68,4.06,9.35,4,9,4S8.32,4.06,8,4.14V5.5C8,5.78,7.78,6,7.5,6S7,5.78,7,5.5V4.55 C5.81,5.25,5,6.52,5,8H4.74C4.47,8,4.25,8.22,4.25,8.49v0.03C4.25,8.78,4.47,9,4.74,9z\"/><path d=\"M9,13c1.86,0,3.41-1.28,3.86-3H5.14C5.59,11.72,7.14,13,9,13z\"/></g></g>",
    error: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm1 15h-2v-2h2v2zm0-4h-2V7h2v6z\"/>",
    event: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M17 12h-5v5h5v-5zM16 1v2H8V1H6v2H5c-1.11 0-1.99.9-1.99 2L3 19c0 1.1.89 2 2 2h14c1.1 0 2-.9 2-2V5c0-1.1-.9-2-2-2h-1V1h-2zm3 18H5V8h14v11z\"/>",
    eventnote: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M17 10H7v2h10v-2zm2-7h-1V1h-2v2H8V1H6v2H5c-1.11 0-1.99.9-1.99 2L3 19c0 1.1.89 2 2 2h14c1.1 0 2-.9 2-2V5c0-1.1-.9-2-2-2zm0 16H5V8h14v11zm-5-5H7v2h7v-2z\"/>",
    expandless: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 8l-6 6 1.41 1.41L12 10.83l4.59 4.58L18 14z\"/>",
    expandmore: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M16.59 8.59L12 13.17 7.41 8.59 6 10l6 6 6-6z\"/>",
    factcheck: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><g><path d=\"M20,3H4C2.9,3,2,3.9,2,5v14c0,1.1,0.9,2,2,2h16c1.1,0,2-0.9,2-2V5 C22,3.9,21.1,3,20,3z M10,17H5v-2h5V17z M10,13H5v-2h5V13z M10,9H5V7h5V9z M14.82,15L12,12.16l1.41-1.41l1.41,1.42L17.99,9 l1.42,1.42L14.82,15z\" fill-rule=\"evenodd\"/></g></g>",
    fileupload: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M9 16h6v-6h4l-7-7-7 7h4zm-4 2h14v2H5z\"/>",
    flag: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M14.4 6L14 4H5v17h2v-7h5.6l.4 2h7V6z\"/>",
    folder: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M10 4H4c-1.1 0-1.99.9-1.99 2L2 18c0 1.1.9 2 2 2h16c1.1 0 2-.9 2-2V8c0-1.1-.9-2-2-2h-8l-2-2z\"/>",
    forum: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M21 6h-2v9H6v2c0 .55.45 1 1 1h11l4 4V7c0-.55-.45-1-1-1zm-4 6V3c0-.55-.45-1-1-1H3c-.55 0-1 .45-1 1v14l4-4h10c.55 0 1-.45 1-1z\"/>",
    gavel: "<g><rect fill=\"none\" height=\"24\" width=\"24\" x=\"0\"/></g><g><g><rect height=\"20\" transform=\"matrix(0.7075 -0.7067 0.7067 0.7075 -5.6854 13.7194)\" width=\"4\" x=\"11.73\" y=\"3.73\"/><rect height=\"8\" transform=\"matrix(0.707 -0.7072 0.7072 0.707 0.3157 11.246)\" width=\"4\" x=\"11.73\" y=\"1.24\"/><rect height=\"8\" transform=\"matrix(0.7071 -0.7071 0.7071 0.7071 -8.1722 7.7256)\" width=\"4\" x=\"3.24\" y=\"9.73\"/><rect height=\"2\" width=\"12\" x=\"1\" y=\"21\"/></g></g>",
    groups: "<rect fill=\"none\" height=\"24\" width=\"24\"/><g><path d=\"M12,12.75c1.63,0,3.07,0.39,4.24,0.9c1.08,0.48,1.76,1.56,1.76,2.73L18,18H6l0-1.61c0-1.18,0.68-2.26,1.76-2.73 C8.93,13.14,10.37,12.75,12,12.75z M4,13c1.1,0,2-0.9,2-2c0-1.1-0.9-2-2-2s-2,0.9-2,2C2,12.1,2.9,13,4,13z M5.13,14.1 C4.76,14.04,4.39,14,4,14c-0.99,0-1.93,0.21-2.78,0.58C0.48,14.9,0,15.62,0,16.43V18l4.5,0v-1.61C4.5,15.56,4.73,14.78,5.13,14.1z M20,13c1.1,0,2-0.9,2-2c0-1.1-0.9-2-2-2s-2,0.9-2,2C18,12.1,18.9,13,20,13z M24,16.43c0-0.81-0.48-1.53-1.22-1.85 C21.93,14.21,20.99,14,20,14c-0.39,0-0.76,0.04-1.13,0.1c0.4,0.68,0.63,1.46,0.63,2.29V18l4.5,0V16.43z M12,6c1.66,0,3,1.34,3,3 c0,1.66-1.34,3-3,3s-3-1.34-3-3C9,7.34,10.34,6,12,6z\"/></g>",
    handshake: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><path d=\"M16.48,10.41c-0.39,0.39-1.04,0.39-1.43,0l-4.47-4.46l-7.05,7.04l-0.66-0.63c-1.17-1.17-1.17-3.07,0-4.24l4.24-4.24 c1.17-1.17,3.07-1.17,4.24,0L16.48,9C16.87,9.39,16.87,10.02,16.48,10.41z M17.18,8.29c0.78,0.78,0.78,2.05,0,2.83 c-1.27,1.27-2.61,0.22-2.83,0l-3.76-3.76l-5.57,5.57c-0.39,0.39-0.39,1.02,0,1.41c0.39,0.39,1.02,0.39,1.42,0l4.62-4.62l0.71,0.71 l-4.62,4.62c-0.39,0.39-0.39,1.02,0,1.41c0.39,0.39,1.02,0.39,1.42,0l4.62-4.62l0.71,0.71l-4.62,4.62c-0.39,0.39-0.39,1.02,0,1.41 c0.39,0.39,1.02,0.39,1.41,0l4.62-4.62l0.71,0.71l-4.62,4.62c-0.39,0.39-0.39,1.02,0,1.41c0.39,0.39,1.02,0.39,1.41,0l8.32-8.34 c1.17-1.17,1.17-3.07,0-4.24l-4.24-4.24c-1.15-1.15-3.01-1.17-4.18-0.06L17.18,8.29z\"/></g>",
    home: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M10 20v-6h4v6h5v-8h3L12 3 2 12h3v8z\"/>",
    inbox: "<path d=\"M0 0h24v24H0V0z\" fill=\"none\"/><path d=\"M19 3H4.99c-1.11 0-1.98.89-1.98 2L3 19c0 1.1.88 2 1.99 2H19c1.1 0 2-.9 2-2V5c0-1.11-.9-2-2-2zm0 12h-4c0 1.66-1.35 3-3 3s-3-1.34-3-3H4.99V5H19v10z\"/>",
    info: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm1 15h-2v-6h2v6zm0-8h-2V7h2v2z\"/>",
    insights: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><g><path d=\"M21,8c-1.45,0-2.26,1.44-1.93,2.51l-3.55,3.56c-0.3-0.09-0.74-0.09-1.04,0l-2.55-2.55C12.27,10.45,11.46,9,10,9 c-1.45,0-2.27,1.44-1.93,2.52l-4.56,4.55C2.44,15.74,1,16.55,1,18c0,1.1,0.9,2,2,2c1.45,0,2.26-1.44,1.93-2.51l4.55-4.56 c0.3,0.09,0.74,0.09,1.04,0l2.55,2.55C12.73,16.55,13.54,18,15,18c1.45,0,2.27-1.44,1.93-2.52l3.56-3.55 C21.56,12.26,23,11.45,23,10C23,8.9,22.1,8,21,8z\"/><polygon points=\"15,9 15.94,6.93 18,6 15.94,5.07 15,3 14.08,5.07 12,6 14.08,6.93\"/><polygon points=\"3.5,11 4,9 6,8.5 4,8 3.5,6 3,8 1,8.5 3,9\"/></g></g>",
    inventory: "<path d=\"M0 0h24v24H0V0z\" fill=\"none\"/><path d=\"M20 2H4c-1 0-2 .9-2 2v3.01c0 .72.43 1.34 1 1.69V20c0 1.1 1.1 2 2 2h14c.9 0 2-.9 2-2V8.7c.57-.35 1-.97 1-1.69V4c0-1.1-1-2-2-2zm-5 12H9v-2h6v2zm5-7H4V4l16-.02V7z\"/>",
    layers: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M11.99 18.54l-7.37-5.73L3 14.07l9 7 9-7-1.63-1.27-7.38 5.74zM12 16l7.36-5.73L21 9l-9-7-9 7 1.63 1.27L12 16z\"/>",
    localshipping: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M20 8h-3V4H3c-1.1 0-2 .9-2 2v11h2c0 1.66 1.34 3 3 3s3-1.34 3-3h6c0 1.66 1.34 3 3 3s3-1.34 3-3h2v-5l-3-4zM6 18.5c-.83 0-1.5-.67-1.5-1.5s.67-1.5 1.5-1.5 1.5.67 1.5 1.5-.67 1.5-1.5 1.5zm13.5-9l1.96 2.5H17V9.5h2.5zm-1.5 9c-.83 0-1.5-.67-1.5-1.5s.67-1.5 1.5-1.5 1.5.67 1.5 1.5-.67 1.5-1.5 1.5z\"/>",
    locationcity: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M15 11V5l-3-3-3 3v2H3v14h18V11h-6zm-8 8H5v-2h2v2zm0-4H5v-2h2v2zm0-4H5V9h2v2zm6 8h-2v-2h2v2zm0-4h-2v-2h2v2zm0-4h-2V9h2v2zm0-4h-2V5h2v2zm6 12h-2v-2h2v2zm0-4h-2v-2h2v2z\"/>",
    locationon: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 2C8.13 2 5 5.13 5 9c0 5.25 7 13 7 13s7-7.75 7-13c0-3.87-3.13-7-7-7zm0 9.5c-1.38 0-2.5-1.12-2.5-2.5s1.12-2.5 2.5-2.5 2.5 1.12 2.5 2.5-1.12 2.5-2.5 2.5z\"/>",
    lock: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M18 8h-1V6c0-2.76-2.24-5-5-5S7 3.24 7 6v2H6c-1.1 0-2 .9-2 2v10c0 1.1.9 2 2 2h12c1.1 0 2-.9 2-2V10c0-1.1-.9-2-2-2zm-6 9c-1.1 0-2-.9-2-2s.9-2 2-2 2 .9 2 2-.9 2-2 2zm3.1-9H8.9V6c0-1.71 1.39-3.1 3.1-3.1 1.71 0 3.1 1.39 3.1 3.1v2z\"/>",
    mail: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M20 4H4c-1.1 0-1.99.9-1.99 2L2 18c0 1.1.9 2 2 2h16c1.1 0 2-.9 2-2V6c0-1.1-.9-2-2-2zm0 4l-8 5-8-5V6l8 5 8-5v2z\"/>",
    memory: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M15 9H9v6h6V9zm-2 4h-2v-2h2v2zm8-2V9h-2V7c0-1.1-.9-2-2-2h-2V3h-2v2h-2V3H9v2H7c-1.1 0-2 .9-2 2v2H3v2h2v2H3v2h2v2c0 1.1.9 2 2 2h2v2h2v-2h2v2h2v-2h2c1.1 0 2-.9 2-2v-2h2v-2h-2v-2h2zm-4 6H7V7h10v10z\"/>",
    notifications: "<path d=\"M12 22c1.1 0 2-.9 2-2h-4c0 1.1.89 2 2 2zm6-6v-5c0-3.07-1.64-5.64-4.5-6.32V4c0-.83-.67-1.5-1.5-1.5s-1.5.67-1.5 1.5v.68C7.63 5.36 6 7.92 6 11v5l-2 2v1h16v-1l-2-2z\"/>",
    payments: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M19 14V6c0-1.1-.9-2-2-2H3c-1.1 0-2 .9-2 2v8c0 1.1.9 2 2 2h14c1.1 0 2-.9 2-2zm-9-1c-1.66 0-3-1.34-3-3s1.34-3 3-3 3 1.34 3 3-1.34 3-3 3zm13-6v11c0 1.1-.9 2-2 2H4v-2h17V7h2z\"/>",
    person: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 12c2.21 0 4-1.79 4-4s-1.79-4-4-4-4 1.79-4 4 1.79 4 4 4zm0 2c-2.67 0-8 1.34-8 4v2h16v-2c0-2.66-5.33-4-8-4z\"/>",
    policy: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><g/><g><path d=\"M21,5l-9-4L3,5v6c0,5.55,3.84,10.74,9,12c2.3-0.56,4.33-1.9,5.88-3.71l-3.12-3.12c-1.94,1.29-4.58,1.07-6.29-0.64 c-1.95-1.95-1.95-5.12,0-7.07c1.95-1.95,5.12-1.95,7.07,0c1.71,1.71,1.92,4.35,0.64,6.29l2.9,2.9C20.29,15.69,21,13.38,21,11V5z\"/><circle cx=\"12\" cy=\"12\" r=\"3\"/></g></g>",
    print: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M19 8H5c-1.66 0-3 1.34-3 3v6h4v4h12v-4h4v-6c0-1.66-1.34-3-3-3zm-3 11H8v-5h8v5zm3-7c-.55 0-1-.45-1-1s.45-1 1-1 1 .45 1 1-.45 1-1 1zm-1-9H6v4h12V3z\"/>",
    public: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm-1 17.93c-3.95-.49-7-3.85-7-7.93 0-.62.08-1.21.21-1.79L9 15v1c0 1.1.9 2 2 2v1.93zm6.9-2.54c-.26-.81-1-1.39-1.9-1.39h-1v-3c0-.55-.45-1-1-1H8v-2h2c.55 0 1-.45 1-1V7h2c1.1 0 2-.9 2-2v-.41c2.93 1.19 5 4.06 5 7.41 0 2.08-.8 3.97-2.1 5.39z\"/>",
    receiptlong: "<path d=\"M0,0h24v24H0V0z\" fill=\"none\"/><g><path d=\"M19.5,3.5L18,2l-1.5,1.5L15,2l-1.5,1.5L12,2l-1.5,1.5L9,2L7.5,3.5L6,2v14H3v3c0,1.66,1.34,3,3,3h12c1.66,0,3-1.34,3-3V2 L19.5,3.5z M19,19c0,0.55-0.45,1-1,1s-1-0.45-1-1v-3H8V5h11V19z\"/><rect height=\"2\" width=\"6\" x=\"9\" y=\"7\"/><rect height=\"2\" width=\"2\" x=\"16\" y=\"7\"/><rect height=\"2\" width=\"6\" x=\"9\" y=\"10\"/><rect height=\"2\" width=\"2\" x=\"16\" y=\"10\"/></g>",
    refresh: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M17.65 6.35C16.2 4.9 14.21 4 12 4c-4.42 0-7.99 3.58-7.99 8s3.57 8 7.99 8c3.73 0 6.84-2.55 7.73-6h-2.08c-.82 2.33-3.04 4-5.65 4-3.31 0-6-2.69-6-6s2.69-6 6-6c1.66 0 3.14.69 4.22 1.78L13 11h7V4l-2.35 2.35z\"/>",
    savings: "<rect fill=\"none\" height=\"24\" width=\"24\"/><g><path d=\"M19.83,7.5l-2.27-2.27c0.07-0.42,0.18-0.81,0.32-1.15C17.96,3.9,18,3.71,18,3.5C18,2.67,17.33,2,16.5,2 c-1.64,0-3.09,0.79-4,2l-5,0C4.46,4,2,6.46,2,9.5S4.5,21,4.5,21l5.5,0v-2h2v2l5.5,0l1.68-5.59L22,14.47V7.5H19.83z M13,9H8V7h5V9z M16,11c-0.55,0-1-0.45-1-1c0-0.55,0.45-1,1-1s1,0.45,1,1C17,10.55,16.55,11,16,11z\"/></g>",
    schedule: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M11.99 2C6.47 2 2 6.48 2 12s4.47 10 9.99 10C17.52 22 22 17.52 22 12S17.52 2 11.99 2zM12 20c-4.42 0-8-3.58-8-8s3.58-8 8-8 8 3.58 8 8-3.58 8-8 8z\"/><path d=\"M12.5 7H11v6l5.25 3.15.75-1.23-4.5-2.67z\"/>",
    search: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M15.5 14h-.79l-.28-.27C15.41 12.59 16 11.11 16 9.5 16 5.91 13.09 3 9.5 3S3 5.91 3 9.5 5.91 16 9.5 16c1.61 0 3.09-.59 4.23-1.57l.27.28v.79l5 4.99L20.49 19l-4.99-5zm-6 0C7.01 14 5 11.99 5 9.5S7.01 5 9.5 5 14 7.01 14 9.5 11.99 14 9.5 14z\"/>",
    send: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M2.01 21L23 12 2.01 3 2 10l15 2-15 2z\"/>",
    settings: "<g><path d=\"M0,0h24v24H0V0z\" fill=\"none\"/><path d=\"M19.14,12.94c0.04-0.3,0.06-0.61,0.06-0.94c0-0.32-0.02-0.64-0.07-0.94l2.03-1.58c0.18-0.14,0.23-0.41,0.12-0.61 l-1.92-3.32c-0.12-0.22-0.37-0.29-0.59-0.22l-2.39,0.96c-0.5-0.38-1.03-0.7-1.62-0.94L14.4,2.81c-0.04-0.24-0.24-0.41-0.48-0.41 h-3.84c-0.24,0-0.43,0.17-0.47,0.41L9.25,5.35C8.66,5.59,8.12,5.92,7.63,6.29L5.24,5.33c-0.22-0.08-0.47,0-0.59,0.22L2.74,8.87 C2.62,9.08,2.66,9.34,2.86,9.48l2.03,1.58C4.84,11.36,4.8,11.69,4.8,12s0.02,0.64,0.07,0.94l-2.03,1.58 c-0.18,0.14-0.23,0.41-0.12,0.61l1.92,3.32c0.12,0.22,0.37,0.29,0.59,0.22l2.39-0.96c0.5,0.38,1.03,0.7,1.62,0.94l0.36,2.54 c0.05,0.24,0.24,0.41,0.48,0.41h3.84c0.24,0,0.44-0.17,0.47-0.41l0.36-2.54c0.59-0.24,1.13-0.56,1.62-0.94l2.39,0.96 c0.22,0.08,0.47,0,0.59-0.22l1.92-3.32c0.12-0.22,0.07-0.47-0.12-0.61L19.14,12.94z M12,15.6c-1.98,0-3.6-1.62-3.6-3.6 s1.62-3.6,3.6-3.6s3.6,1.62,3.6,3.6S13.98,15.6,12,15.6z\"/></g>",
    shield: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 1L3 5v6c0 5.55 3.84 10.74 9 12 5.16-1.26 9-6.45 9-12V5l-9-4z\"/>",
    smarttoy: "<g><rect fill=\"none\" height=\"24\" width=\"24\" y=\"0\"/></g><g><path d=\"M20,9V7c0-1.1-0.9-2-2-2h-3c0-1.66-1.34-3-3-3S9,3.34,9,5H6C4.9,5,4,5.9,4,7v2c-1.66,0-3,1.34-3,3c0,1.66,1.34,3,3,3v4 c0,1.1,0.9,2,2,2h12c1.1,0,2-0.9,2-2v-4c1.66,0,3-1.34,3-3C23,10.34,21.66,9,20,9z M7.5,11.5C7.5,10.67,8.17,10,9,10 s1.5,0.67,1.5,1.5S9.83,13,9,13S7.5,12.33,7.5,11.5z M16,17H8v-2h8V17z M15,13c-0.83,0-1.5-0.67-1.5-1.5S14.17,10,15,10 s1.5,0.67,1.5,1.5S15.83,13,15,13z\"/></g>",
    speed: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M20.38 8.57l-1.23 1.85a8 8 0 0 1-.22 7.58H5.07A8 8 0 0 1 15.58 6.85l1.85-1.23A10 10 0 0 0 3.35 19a2 2 0 0 0 1.72 1h13.85a2 2 0 0 0 1.74-1 10 10 0 0 0-.27-10.44zm-9.79 6.84a2 2 0 0 0 2.83 0l5.66-8.49-8.49 5.66a2 2 0 0 0 0 2.83z\"/>",
    star: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 17.27 18.18 21l-1.64-7.03L22 9.24l-7.19-.61L12 2 9.19 8.63 2 9.24l5.46 4.73L5.82 21z\"/>",
    storage: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M2 20h20v-4H2v4zm2-3h2v2H4v-2zM2 4v4h20V4H2zm4 3H4V5h2v2zm-4 7h20v-4H2v4zm2-3h2v2H4v-2z\"/>",
    support: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><path d=\"M12,2C6.48,2,2,6.48,2,12c0,5.52,4.48,10,10,10s10-4.48,10-10C22,6.48,17.52,2,12,2z M19.46,9.12l-2.78,1.15 c-0.51-1.36-1.58-2.44-2.95-2.94l1.15-2.78C16.98,5.35,18.65,7.02,19.46,9.12z M12,15c-1.66,0-3-1.34-3-3s1.34-3,3-3s3,1.34,3,3 S13.66,15,12,15z M9.13,4.54l1.17,2.78c-1.38,0.5-2.47,1.59-2.98,2.97L4.54,9.13C5.35,7.02,7.02,5.35,9.13,4.54z M4.54,14.87 l2.78-1.15c0.51,1.38,1.59,2.46,2.97,2.96l-1.17,2.78C7.02,18.65,5.35,16.98,4.54,14.87z M14.88,19.46l-1.15-2.78 c1.37-0.51,2.45-1.59,2.95-2.97l2.78,1.17C18.65,16.98,16.98,18.65,14.88,19.46z\"/></g>",
    sync: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 4V1L8 5l4 4V6c3.31 0 6 2.69 6 6 0 1.01-.25 1.97-.7 2.8l1.46 1.46C19.54 15.03 20 13.57 20 12c0-4.42-3.58-8-8-8zm0 14c-3.31 0-6-2.69-6-6 0-1.01.25-1.97.7-2.8L5.24 7.74C4.46 8.97 4 10.43 4 12c0 4.42 3.58 8 8 8v3l4-4-4-4v3z\"/>",
    task: "<g><path d=\"M0,0h24v24H0V0z\" fill=\"none\"/></g><g><path d=\"M14,2H6C4.9,2,4.01,2.9,4.01,4L4,20c0,1.1,0.89,2,1.99,2H18c1.1,0,2-0.9,2-2V8L14,2z M10.94,18L7.4,14.46l1.41-1.41 l2.12,2.12l4.24-4.24l1.41,1.41L10.94,18z M13,9V3.5L18.5,9H13z\"/></g>",
    terminal: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><path d=\"M20,4H4C2.89,4,2,4.9,2,6v12c0,1.1,0.89,2,2,2h16c1.1,0,2-0.9,2-2V6C22,4.9,21.11,4,20,4z M20,18H4V8h16V18z M18,17h-6v-2 h6V17z M7.5,17l-1.41-1.41L8.67,13l-2.59-2.59L7.5,9l4,4L7.5,17z\"/></g>",
    timer: "<g><rect fill=\"none\" height=\"24\" width=\"24\"/></g><g><g><rect height=\"2\" width=\"6\" x=\"9\" y=\"1\"/><path d=\"M19.03,7.39l1.42-1.42c-0.43-0.51-0.9-0.99-1.41-1.41l-1.42,1.42C16.07,4.74,14.12,4,12,4c-4.97,0-9,4.03-9,9 c0,4.97,4.02,9,9,9s9-4.03,9-9C21,10.88,20.26,8.93,19.03,7.39z M13,14h-2V8h2V14z\"/></g></g>",
    trendingdown: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M16 18l2.29-2.29-4.88-4.88-4 4L2 7.41 3.41 6l6 6 4-4 6.3 6.29L22 12v6z\"/>",
    trendingup: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M16 6l2.29 2.29-4.88 4.88-4-4L2 16.59 3.41 18l6-6 4 4 6.3-6.29L22 12V6z\"/>",
    verifieduser: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M12 1L3 5v6c0 5.55 3.84 10.74 9 12 5.16-1.26 9-6.45 9-12V5l-9-4zm-2 16l-4-4 1.41-1.41L10 14.17l6.59-6.59L18 9l-8 8z\"/>",
    warning: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M1 21h22L12 2 1 21zm12-3h-2v-2h2v2zm0-4h-2v-4h2v4z\"/>",
    work: "<path d=\"M0 0h24v24H0z\" fill=\"none\"/><path d=\"M20 6h-4V4c0-1.11-.89-2-2-2h-4c-1.11 0-2 .89-2 2v2H4c-1.11 0-1.99.89-1.99 2L2 19c0 1.11.89 2 2 2h16c1.11 0 2-.89 2-2V8c0-1.11-.89-2-2-2zm-6 0h-4V4h4v2z\"/>"
  };
  var defaults = { baseUrl: '', getToken: null, getEndpointToken: null, on: null, actions: null };

  // ---- Interazioni: ogni elemento disegnato e' registrato (bind) con i suoi dati; gli eventi sono delegati ----
  var BOUND = typeof WeakMap !== 'undefined' ? new WeakMap() : null;
  var globalHandlers = {};   // MacbethDashboard.on(nome, fn): tutti i widget della pagina
  var actionRegistry = {};   // MacbethDashboard.actions.register(nome, fn): azioni dichiarate nel JSON
  var STYLE_KIND = {
    list: 'row', table: 'row', progress: 'row', statuslist: 'row', segbar: 'row', trendstat: 'row', sparkrows: 'row',
    counter: 'value', gauge: 'value', ringset: 'value', spotlight: 'value', hero: 'value',
    kpitile: 'tile', tile: 'tile', quicklink: 'tile', metrictile: 'tile', thumbcards: 'tile', statmini: 'tile', tasklist: 'row', focus: 'value', emptystate: 'value', cardlist: 'card', datalist: 'row', datatable: 'row'
  };
  // Parte testuale dell'elemento su cui e' avvenuto l'evento (in ordine di priorita').
  var PARTS = [['icon', /icon/], ['badge', /(badge|tag|pill|chip)/], ['legend', /legend/], ['description', /(desc|caption|overline)/],
    ['label', /(label|lbl|name|title|axis)/], ['value', /(value|num|big|total|ringval|val)/]];


  function el(tag, cls, text) {
    var e = document.createElement(tag);
    if (cls) { e.className = cls; }
    if (text !== undefined && text !== null) { e.textContent = text; }
    return e;
  }

  function svg(tag, attrs) {
    var e = document.createElementNS(SVGNS, tag);
    for (var k in attrs) { if (Object.prototype.hasOwnProperty.call(attrs, k)) { e.setAttribute(k, attrs[k]); } }
    return e;
  }

  function colorOf(name) { return COLORS[name] || COLORS.neutral; }

  function fmt(value, f) {
    f = f || {};
    if (value === null || value === undefined) { return '\u2014'; }
    var d = f.decimals || 0;
    var nf;
    switch (f.type) {
      case 'percent':
        return new Intl.NumberFormat(LOCALE, { minimumFractionDigits: d, maximumFractionDigits: d }).format(value) + '%';
      case 'currency':
        nf = new Intl.NumberFormat(LOCALE, { style: 'currency', currency: f.currency || 'EUR', minimumFractionDigits: d, maximumFractionDigits: d });
        return nf.format(value);
      case 'duration':
        return duration(value);
      default:
        nf = new Intl.NumberFormat(LOCALE, { minimumFractionDigits: d, maximumFractionDigits: d });
        return nf.format(value) + (f.unit ? '\u00a0' + f.unit : '');
    }
  }

  function duration(seconds) {
    var s = Math.round(seconds);
    if (s < 60) { return s + ' s'; }
    var m = Math.floor(s / 60);
    if (m < 60) { return m + ' min' + (s % 60 ? ' ' + (s % 60) + ' s' : ''); }
    var h = Math.floor(m / 60);
    return h + ' h' + (m % 60 ? ' ' + (m % 60) + ' min' : '');
  }

  function shortNum(n) {
    var a = Math.abs(n);
    if (a >= 1000000) { return (n / 1000000).toFixed(1).replace('.', POINT) + 'M'; }
    if (a >= 1000) { return (n / 1000).toFixed(1).replace('.', POINT) + 'k'; }
    return String(Math.round(n * 100) / 100).replace('.', POINT);
  }

  function niceMax(max) {
    if (max <= 0) { return 1; }
    var pow = Math.pow(10, Math.floor(Math.log(max) / Math.LN10));
    var n = max / pow;
    var nice = n <= 1 ? 1 : n <= 2 ? 2 : n <= 5 ? 5 : 10;
    return nice * pow;
  }

  function seriesColor(i, series) {
    return PALETTE[i % PALETTE.length];
  }

  function Tooltip(body) {
    var tip = el('div', 'dbm-tip');
    tip.style.display = 'none';
    body.appendChild(tip);
    return {
      show: function (evt, html) {
        var box = body.getBoundingClientRect();
        var bd = BOUND && evt.target && BOUND.get(evt.target);
        tip.textContent = html + (bd && bd.description ? '\n' + bd.description : '');
        tip.style.display = 'block';
        var x = evt.clientX - box.left + 12;
        var y = evt.clientY - box.top - 8;
        if (x + tip.offsetWidth > box.width) { x = box.width - tip.offsetWidth - 4; }
        tip.style.left = Math.max(0, x) + 'px';
        tip.style.top = Math.max(0, y - tip.offsetHeight) + 'px';
      },
      hide: function () { tip.style.display = 'none'; }
    };
  }

  function legend(parent, items) {
    var box = el('div', 'dbm-legend');
    items.forEach(function (it) {
      var li = el('span', 'dbm-legend-item');
      var dot = el('i', 'dbm-dot');
      dot.style.background = it.color;
      li.appendChild(dot);
      li.appendChild(document.createTextNode(it.label));
      box.appendChild(li);
    });
    parent.appendChild(box);
  }

  function emptyState(body, text) {
    body.appendChild(el('div', 'dbm-empty', text || 'Nessun dato disponibile'));
  }

  function trend(value) {
    if (value.previous === null || value.previous === undefined || value.value === null || value.value === undefined) { return null; }
    var diff = value.value - value.previous;
    var pct = value.previous !== 0 ? (diff / Math.abs(value.previous)) * 100 : (diff === 0 ? 0 : 100);
    var t = el('span', 'dbm-trend ' + (diff > 0 ? 'dbm-up' : diff < 0 ? 'dbm-down' : 'dbm-flat'));
    t.textContent = (diff > 0 ? '\u25b2 ' : diff < 0 ? '\u25bc ' : '\u25ac ') + Math.abs(pct).toFixed(1).replace('.', ',') + '%';
    t.title = 'Periodo precedente: ' + fmt(value.previous, value.format);
    return t;
  }

  function valueText(v) { return v.text !== null && v.text !== undefined && (v.value === null || v.value === undefined) ? v.text : fmt(v.value, v.format); }

  function chartSize(body) {
    return { w: Math.max(260, body.clientWidth || 360), h: 240 };
  }

  function seriesOf(data) {
    if (data.series && data.series.length) { return data.series; }
    if (data.values && data.values.length) {
      return [{ name: data.title || '', format: data.values[0].format, points: data.values.map(function (v) { return { label: v.label, value: v.value || 0 }; }) }];
    }
    return [];
  }


  // Nome colore -> classe gradiente. Alias semantici e nomi cromatici.
  var COLOR_ALIAS = { success: 'green', warning: 'orange', error: 'red', info: 'blue', neutral: 'slate' };
  function gradName(name) {
    name = COLOR_ALIAS[name] || name;
    return /^(blue|green|purple|orange|teal|cyan|darkgreen|red|gold|indigo|slate)$/.test(name) ? name : 'slate';
  }

  function icon(name, cls) {
    var key = String(name || '').toLowerCase().replace(/[^a-z0-9]/g, '');
    var s = svg('svg', { viewBox: '0 0 24 24', 'aria-hidden': 'true', focusable: 'false' });
    s.setAttribute('class', 'dbm-icon' + (cls ? ' ' + cls : ''));
    s.innerHTML = ICONS[key] || '';
    return s;
  }

  function hasIcon(name) { return !!ICONS[String(name || '').toLowerCase().replace(/[^a-z0-9]/g, '')]; }

  function subText(v) {
    if (v.sub !== null && v.sub !== undefined) { return v.sub; }
    if (v.previous === null || v.previous === undefined || v.value === null || v.value === undefined) { return ''; }
    var diff = v.value - v.previous;
    var pct = v.previous !== 0 ? (diff / Math.abs(v.previous)) * 100 : (diff === 0 ? 0 : 100);
    return (diff > 0 ? '\u25b2 ' : diff < 0 ? '\u25bc ' : '\u25ac ') + Math.abs(pct).toFixed(1).replace('.', ',') + '% vs periodo prec.';
  }

  function clickable(node, v, ctx) {
    ctx.bind(node, { key: v.key, label: v.label, value: v.value, url: v.url || null });
  }

  var renderers = {};

  renderers.counter = function (body, data, ctx) {
    var grid = el('div', 'dbm-counters');
    data.values.forEach(function (v) {
      var color = (v.format && v.format.color) || 'neutral';
      var card = el('div', 'dbm-stat dbm-clickable');
      card.style.borderLeftColor = colorOf(color);
      var icon = el('div', 'dbm-stat-icon', GLYPHS[color] || GLYPHS.neutral);
      icon.style.background = colorOf(color) + '1f';
      icon.style.color = colorOf(color);
      var txt = el('div', 'dbm-stat-body');
      txt.appendChild(el('div', 'dbm-stat-label', v.label));
      txt.appendChild(el('div', 'dbm-stat-value', valueText(v)));
      var t = trend(v);
      if (t) { txt.appendChild(t); }
      card.appendChild(icon);
      card.appendChild(txt);
      ctx.bind(card, { key: v.key, label: v.label, value: v.value });
      grid.appendChild(card);
    });
    body.appendChild(grid);
  };

  renderers.list = function (body, data, ctx) {
    var ul = el('ul', 'dbm-list');
    data.values.forEach(function (v) {
      var li = el('li', 'dbm-list-row dbm-clickable');
      var dot = el('i', 'dbm-dot');
      dot.style.background = colorOf((v.format && v.format.color) || 'neutral');
      li.appendChild(dot);
      li.appendChild(el('span', 'dbm-list-label', v.label));
      li.appendChild(el('span', 'dbm-list-value', valueText(v)));
      var t = trend(v);
      if (t) { li.appendChild(t); }
      ctx.bind(li, { key: v.key, label: v.label, value: v.value });
      ul.appendChild(li);
    });
    body.appendChild(ul);
  };

  renderers.progress = function (body, data, ctx) {
    var box = el('div', 'dbm-progress-list');
    data.values.forEach(function (v) {
      var max = v.max || (v.format && v.format.type === 'percent' ? 100 : 0);
      var pct = max > 0 ? Math.max(0, Math.min(100, ((v.value || 0) / max) * 100)) : 0;
      var row = el('div', 'dbm-progress dbm-clickable');
      var head = el('div', 'dbm-progress-head');
      head.appendChild(el('span', 'dbm-progress-label', v.label));
      head.appendChild(el('span', 'dbm-progress-value', valueText(v) + (max && !(v.format && (v.format.type === 'percent' || v.format.hideMax)) ? ' / ' + fmt(max, v.format) : '')));
      var track = el('div', 'dbm-track');
      var bar = el('div', 'dbm-bar');
      bar.style.width = pct + '%';
      bar.style.background = colorOf((v.format && v.format.color) || 'info');
      track.appendChild(bar);
      row.appendChild(head);
      row.appendChild(track);
      ctx.bind(row, { key: v.key, label: v.label, value: v.value });
      box.appendChild(row);
    });
    body.appendChild(box);
  };

  renderers.gauge = function (body, data, ctx) {
    var v = data.values[0];
    var max = v.max || (v.format && v.format.type === 'percent' ? 100 : 100);
    var pct = Math.max(0, Math.min(1, (v.value || 0) / max));
    var color = colorOf((v.format && v.format.color) || 'info');
    var r = 80, cx = 100, cy = 100;
    var s = svg('svg', { viewBox: '0 -16 200 128', 'class': 'dbm-gauge' });
    function arc(frac) {
      var a = Math.PI * (1 - frac);
      return 'M ' + (cx - r) + ' ' + cy + ' A ' + r + ' ' + r + ' 0 ' + (frac > 0.5 ? 1 : 0) + ' 1 ' + (cx + r * Math.cos(a)) + ' ' + (cy - r * Math.sin(a));
    }
    s.appendChild(svg('path', { d: arc(0.9999), 'class': 'dbm-gauge-track' }));
    s.appendChild(svg('path', { d: arc(Math.max(pct, 0.0001)), 'class': 'dbm-gauge-fill', stroke: color }));
    var t = svg('text', { x: cx, y: cy - 6, 'text-anchor': 'middle', 'class': 'dbm-gauge-value' });
    t.textContent = valueText(v);
    s.appendChild(t);
    var wrap = el('div', 'dbm-gauge-wrap dbm-clickable');
    wrap.appendChild(s);
    wrap.appendChild(el('div', 'dbm-gauge-label', v.label));
    ctx.bind(wrap, { key: v.key, label: v.label, value: v.value });
    body.appendChild(wrap);
  };

  function axes(s, size, pad, labels, maxV, fmtY) {
    var ticks = 4;
    for (var i = 0; i <= ticks; i++) {
      var y = pad.top + ((size.h - pad.top - pad.bottom) * (1 - i / ticks));
      s.appendChild(svg('line', { x1: pad.left, x2: size.w - pad.right, y1: y, y2: y, 'class': 'dbm-grid' }));
      var tx = svg('text', { x: pad.left - 6, y: y + 4, 'text-anchor': 'end', 'class': 'dbm-axis' });
      tx.textContent = fmtY((maxV * i) / ticks);
      s.appendChild(tx);
    }
    var step = Math.max(1, Math.ceil(labels.length / Math.floor((size.w - pad.left - pad.right) / 54)));
    labels.forEach(function (lab, i) {
      if (i % step !== 0) { return; }
      var slot = (size.w - pad.left - pad.right) / labels.length;
      var x = pad.left + slot * i + slot / 2;
      var tx = svg('text', { x: x, y: size.h - pad.bottom + 16, 'text-anchor': 'middle', 'class': 'dbm-axis' });
      tx.textContent = lab.length > 9 ? lab.slice(0, 8) + '\u2026' : lab;
      s.appendChild(tx);
    });
  }

  function pointsMax(series) {
    var m = 0;
    series.forEach(function (se) { se.points.forEach(function (p) { if (p.value > m) { m = p.value; } }); });
    return niceMax(m);
  }

  renderers.bar = function (body, data, ctx) {
    var series = seriesOf(data);
    if (!series.length || !series[0].points.length) { return emptyState(body); }
    var size = chartSize(body), pad = { top: 22, right: 10, bottom: 28, left: 44 };
    var labels = series[0].points.map(function (p) { return p.label; });
    var maxV = pointsMax(series), tip = Tooltip(body);
    var s = svg('svg', { viewBox: '0 0 ' + size.w + ' ' + size.h, 'class': 'dbm-chart', width: '100%', height: size.h });
    axes(s, size, pad, labels, maxV, shortNum);
    var slot = (size.w - pad.left - pad.right) / labels.length;
    var inner = slot * 0.7, bw = inner / series.length;
    var ph = size.h - pad.top - pad.bottom;
    series.forEach(function (se, si) {
      se.points.forEach(function (p, pi) {
        var h = ph * (p.value / maxV);
        var x = pad.left + slot * pi + (slot - inner) / 2 + bw * si;
        var rect = svg('rect', { x: x, y: pad.top + ph - h, width: Math.max(2, bw - 2), height: Math.max(0, h), rx: 4, fill: seriesColor(si), 'class': 'dbm-clickable' });
        rect.addEventListener('mousemove', function (e) { tip.show(e, (se.name ? se.name + ' \u2022 ' : '') + p.label + ': ' + fmt(p.value, se.format)); });
        rect.addEventListener('mouseleave', tip.hide);
        ctx.bind(rect, { key: p.label, label: p.label, value: p.value, series: se.name });
        s.appendChild(rect);
        if (series.length === 1 && labels.length <= 14) {
          var t = svg('text', { x: x + (bw - 2) / 2, y: pad.top + ph - h - 5, 'text-anchor': 'middle', 'class': 'dbm-barvalue' });
          t.textContent = shortNum(p.value);
          s.appendChild(t);
        }
      });
    });
    body.appendChild(s);
    if (series.length > 1) { legend(body, series.map(function (se, i) { return { label: se.name, color: seriesColor(i) }; })); }
  };

  function smoothPath(pts) {
    if (pts.length < 2) { return 'M ' + pts[0].x + ' ' + pts[0].y; }
    var d = 'M ' + pts[0].x + ' ' + pts[0].y;
    for (var i = 0; i < pts.length - 1; i++) {
      var p0 = pts[i - 1] || pts[i], p1 = pts[i], p2 = pts[i + 1], p3 = pts[i + 2] || p2;
      var c1x = p1.x + (p2.x - p0.x) / 6, c1y = p1.y + (p2.y - p0.y) / 6;
      var c2x = p2.x - (p3.x - p1.x) / 6, c2y = p2.y - (p3.y - p1.y) / 6;
      d += ' C ' + c1x + ' ' + c1y + ', ' + c2x + ' ' + c2y + ', ' + p2.x + ' ' + p2.y;
    }
    return d;
  }

  renderers.line = function (body, data, ctx) {
    var series = seriesOf(data);
    if (!series.length || !series[0].points.length) { return emptyState(body); }
    var size = chartSize(body), pad = { top: 16, right: 14, bottom: 28, left: 44 };
    var labels = series[0].points.map(function (p) { return p.label; });
    var maxV = pointsMax(series), tip = Tooltip(body);
    var s = svg('svg', { viewBox: '0 0 ' + size.w + ' ' + size.h, 'class': 'dbm-chart', width: '100%', height: size.h });
    axes(s, size, pad, labels, maxV, shortNum);
    var slot = (size.w - pad.left - pad.right) / labels.length, ph = size.h - pad.top - pad.bottom;
    series.forEach(function (se, si) {
      var color = seriesColor(si);
      var pts = se.points.map(function (p, i) { return { x: pad.left + slot * i + slot / 2, y: pad.top + ph * (1 - p.value / maxV), p: p }; });
      var line = smoothPath(pts);
      s.appendChild(svg('path', { d: line + ' L ' + pts[pts.length - 1].x + ' ' + (pad.top + ph) + ' L ' + pts[0].x + ' ' + (pad.top + ph) + ' Z', fill: color, 'fill-opacity': 0.1 }));
      s.appendChild(svg('path', { d: line, fill: 'none', stroke: color, 'stroke-width': 2.5, 'stroke-linecap': 'round' }));
      pts.forEach(function (pt) {
        var c = svg('circle', { cx: pt.x, cy: pt.y, r: 4, fill: '#fff', stroke: color, 'stroke-width': 2, 'class': 'dbm-clickable' });
        c.addEventListener('mousemove', function (e) { tip.show(e, (se.name ? se.name + ' \u2022 ' : '') + pt.p.label + ': ' + fmt(pt.p.value, se.format)); });
        c.addEventListener('mouseleave', tip.hide);
        ctx.bind(c, { key: pt.p.label, label: pt.p.label, value: pt.p.value, series: se.name });
        s.appendChild(c);
      });
    });
    body.appendChild(s);
    if (series.length > 1) { legend(body, series.map(function (se, i) { return { label: se.name, color: seriesColor(i) }; })); }
  };

  renderers.donut = function (body, data, ctx) {
    var se = seriesOf(data)[0];
    if (!se || !se.points.length) { return emptyState(body); }
    var total = se.points.reduce(function (a, p) { return a + p.value; }, 0);
    if (total <= 0) { return emptyState(body); }
    var tip = Tooltip(body), r = 42, w = 84, c = 100;   // torta: il tratto copre tutto il raggio, nessun foro
    var s = svg('svg', { viewBox: '0 0 200 200', 'class': 'dbm-donut' });
    var angle = -Math.PI / 2;
    se.points.forEach(function (p, i) {
      var frac = p.value / total;
      if (frac <= 0) { return; }
      var a2 = angle + frac * Math.PI * 2 - (frac === 1 ? 0.0001 : 0);
      var path = svg('path', {
        d: 'M ' + (c + r * Math.cos(angle)) + ' ' + (c + r * Math.sin(angle)) + ' A ' + r + ' ' + r + ' 0 ' + (frac > 0.5 ? 1 : 0) + ' 1 ' + (c + r * Math.cos(a2)) + ' ' + (c + r * Math.sin(a2)),
        fill: 'none', stroke: seriesColor(i), 'stroke-width': w, 'class': 'dbm-clickable'
      });
      path.addEventListener('mousemove', function (e) { tip.show(e, p.label + ': ' + fmt(p.value, se.format) + ' (' + (frac * 100).toFixed(1).replace('.', ',') + '%)'); });
      path.addEventListener('mouseleave', tip.hide);
      ctx.bind(path, { key: p.label, label: p.label, value: p.value, series: se.name });
      s.appendChild(path);
      angle = a2;
    });
    var t1 = svg('text', { x: c, y: c + 6, 'text-anchor': 'middle', 'class': 'dbm-donut-total' });
    t1.textContent = shortNum(total);
    s.appendChild(t1);
    var wrap = el('div', 'dbm-donut-wrap');
    wrap.appendChild(s);
    body.appendChild(wrap);
    legend(body, se.points.map(function (p, i) { return { label: p.label + ' (' + fmt(p.value, se.format) + ')', color: seriesColor(i) }; }));
  };

  renderers.table = function (body, data, ctx) {
    var table = el('table', 'dbm-table');
    var head = el('tr');
    var rows = [];
    if (data.series && data.series.length) {
      head.appendChild(el('th', null, ''));
      data.series.forEach(function (se) { head.appendChild(el('th', 'dbm-num', se.name)); });
      data.series[0].points.forEach(function (p, i) {
        rows.push({ label: p.label, cells: data.series.map(function (se) { return se.points[i] ? fmt(se.points[i].value, se.format) : '\u2014'; }), key: p.label, value: p.value });
      });
    } else {
      head.appendChild(el('th', null, 'Indicatore'));
      head.appendChild(el('th', 'dbm-num', 'Valore'));
      data.values.forEach(function (v) { rows.push({ label: v.label, cells: [valueText(v)], key: v.key, value: v.value }); });
    }
    var thead = el('thead'); thead.appendChild(head); table.appendChild(thead);
    var tbody = el('tbody');
    rows.forEach(function (row) {
      var tr = el('tr', 'dbm-clickable');
      tr.appendChild(el('td', null, row.label));
      row.cells.forEach(function (c) { tr.appendChild(el('td', 'dbm-num', c)); });
      ctx.bind(tr, { key: row.key, label: row.label, value: row.value });
      tbody.appendChild(tr);
    });
    table.appendChild(tbody);
    var wrap = el('div', 'dbm-table-wrap');
    wrap.appendChild(table);
    body.appendChild(wrap);
  };


  // ---- Tessere KPI a gradiente ----
  renderers.kpitile = function (body, data, ctx) {
    var grid = el('div', 'dbm-kpi-grid');
    data.values.forEach(function (v, i) {
      var card = el('div', 'dbm-kpi dbm-g-' + gradName((v.format && v.format.color) || 'blue') + ' dbm-up dbm-d' + ((i % 2) + 1));
      if (v.description) { card.setAttribute('data-dbm-tip', v.description); }
      var ic = el('div', 'dbm-kpi-icon');
      ic.appendChild(icon(v.icon || 'insights'));
      var d = el('div', 'dbm-kpi-data');
      d.appendChild(el('div', 'dbm-kpi-title', v.label));
      d.appendChild(el('div', 'dbm-kpi-value', valueText(v)));
      d.appendChild(el('div', 'dbm-kpi-sub', subText(v)));
      card.appendChild(ic);
      card.appendChild(d);
      clickable(card, v, ctx);
      grid.appendChild(card);
    });
    body.appendChild(grid);
  };

  // ---- Tessera categoria ----
  renderers.tile = function (body, data, ctx) {
    var grid = el('div', 'dbm-tile-grid');
    data.values.forEach(function (v) {
      var card = el('div', 'dbm-tile dbm-g-' + gradName((v.format && v.format.color) || 'slate'));
      card.appendChild(el('div', 'dbm-tile-bg'));
      var c = el('div', 'dbm-tile-content');
      if (v.icon) { var ic = el('span', 'dbm-tile-icon'); ic.appendChild(icon(v.icon)); c.appendChild(ic); }
      c.appendChild(el('div', 'dbm-tile-value', valueText(v)));
      c.appendChild(el('div', 'dbm-tile-label', v.label));
      if (v.description) { c.appendChild(el('div', 'dbm-tile-desc', v.description)); }
      card.appendChild(c);
      clickable(card, v, ctx);
      grid.appendChild(card);
    });
    body.appendChild(grid);
  };

  // ---- Collegamenti rapidi ----
  renderers.quicklink = function (body, data, ctx) {
    var grid = el('div', 'dbm-ql-grid');
    data.values.forEach(function (v) {
      var card = el('div', 'dbm-ql');
      var ic = icon(v.icon || 'dashboard', 'dbm-ql-icon');
      ic.style.color = colorOf((v.format && v.format.color) || 'info');
      card.appendChild(ic);
      card.appendChild(el('div', 'dbm-ql-text', v.label));
      if (v.value !== null && v.value !== undefined) { card.appendChild(el('div', 'dbm-ql-count', valueText(v))); }
      clickable(card, v, ctx);
      grid.appendChild(card);
    });
    body.appendChild(grid);
  };

  // ---- Card con barra colorata, espandibili: sezioni di voci collegate, "vedi tutte", paginazione ----
  function itemRow(it, parent, sec, ctx, open) {
    var row = el('div', 'dbm-inner' + (it.url ? ' dbm-clickable' : ''));
    row.appendChild(el('div', 'dbm-inner-accent dbm-i-' + gradName(it.color || parent.color || 'info')));
    var b = el('div', 'dbm-inner-body');
    b.appendChild(el('div', 'dbm-inner-title', it.label));
    if (it.tags && it.tags.length) {
      var m = el('div', 'dbm-inner-meta');
      it.tags.forEach(function (t) { m.appendChild(el('span', 'dbm-tag dbm-t-' + gradName(t.color || 'slate'), t.text)); });
      b.appendChild(m);
    }
    row.appendChild(b);
    ctx.bind(row, { key: it.key || it.label, label: it.label, url: it.url || null, parentKey: parent.key, section: sec.key || sec.title, kind: 'item' });
    row.addEventListener('click', function (e) { e.stopPropagation(); });
    return row;
  }

  renderers.cardlist = function (body, data, ctx) {
    var size = data.pageSize | 0;
    var page = 1;
    var box = el('div', 'dbm-cards');
    var pager = el('div', 'dbm-pager');
    function draw() {
      box.innerHTML = '';
      var vals = size > 0 ? data.values.slice((page - 1) * size, page * size) : data.values;
      vals.forEach(function (v) {
        var color = (v.format && v.format.color) || 'info';
        var sections = v.sections || [];
        var expandable = sections.length > 0;
        var card = el('div', 'dbm-card' + (expandable || v.url ? ' dbm-clickable' : ''));
        card.appendChild(el('div', 'dbm-card-accent dbm-a-' + gradName(color)));
        var b = el('div', 'dbm-card-body');
        var h = el('div', 'dbm-card-head');
        h.appendChild(el('span', 'dbm-card-title', v.label));
        if (v.badge) { h.appendChild(el('span', 'dbm-chip dbm-c-' + gradName(v.badgeColor || color), v.badge)); }
        b.appendChild(h);
        if (v.meta && v.meta.length) {
          var m = el('div', 'dbm-card-meta');
          v.meta.forEach(function (x) { var sp = el('span', 'dbm-card-metaitem'); if (x.icon) { sp.appendChild(icon(x.icon)); } sp.appendChild(document.createTextNode(x.text)); m.appendChild(sp); });
          b.appendChild(m);
        }
        if (v.description) { b.appendChild(el('div', 'dbm-card-desc', v.description)); }
        if (v.stats && v.stats.length) {
          var st = el('div', 'dbm-card-stats');
          v.stats.forEach(function (x) { var sp = el('span', 'dbm-card-stat' + (x.color === 'warning' ? ' dbm-warn' : '')); if (x.icon) { sp.appendChild(icon(x.icon)); } sp.appendChild(document.createTextNode(x.text)); st.appendChild(sp); });
          b.appendChild(st);
        }
        var extra = null, chev = null;
        if (expandable) {
          extra = el('div', 'dbm-card-extra');
          extra.hidden = true;
          sections.forEach(function (sec) {
            var items = sec.items || [];
            var limit = sec.maxItems > 0 ? sec.maxItems : items.length;
            var t = el('div', 'dbm-overline');
            if (sec.icon) { t.appendChild(icon(sec.icon)); }
            t.appendChild(document.createTextNode(sec.title + ' (' + (sec.count !== undefined && sec.count !== null ? sec.count : items.length) + ')'));
            extra.appendChild(t);
            if (!items.length) { extra.appendChild(el('div', 'dbm-caption', sec.empty || 'Nessun elemento.')); }
            items.slice(0, limit).forEach(function (it) { extra.appendChild(itemRow(it, v, sec, ctx)); });
            if (items.length > limit || sec.moreUrl) {
              var more = el('div', 'dbm-more dbm-clickable', '+' + Math.max(0, items.length - limit) + ' ' + (sec.moreLabel || 'Vedi tutti'));
              ctx.bind(more, { key: v.key, label: sec.moreLabel || 'Vedi tutti', url: sec.moreUrl || null, parentKey: v.key, section: sec.key || sec.title, kind: 'section' });
              more.addEventListener('click', function (e) { e.stopPropagation(); });
              extra.appendChild(more);
            }
          });
          b.appendChild(extra);
          chev = el('div', 'dbm-chevron');
          chev.appendChild(icon('expandmore'));
          b.appendChild(chev);
          ctx.bind(card, { key: v.key, label: v.label, url: v.url || null, kind: 'card' });
          card.addEventListener('click', function () {
            var open = extra.hidden;
            extra.hidden = !open;
            card.classList.toggle('dbm-open', open);
            chev.innerHTML = '';
            chev.appendChild(icon(open ? 'expandless' : 'expandmore'));
            ctx.toggle({ key: v.key, label: v.label, open: open });
          });
        } else {
          ctx.bind(card, { key: v.key, label: v.label, url: v.url });
        }
        card.appendChild(b);
        box.appendChild(card);
      });
      pager.innerHTML = '';
      var pages = size > 0 ? Math.ceil(data.values.length / size) : 1;
      if (pages > 1) {
        for (var i = 1; i <= pages; i++) {
          (function (n) {
            var btn = el('button', 'dbm-page' + (n === page ? ' dbm-on' : ''), String(n));
            btn.type = 'button';
            btn.addEventListener('click', function () { page = n; draw(); });
            pager.appendChild(btn);
          })(i);
        }
      }
    }
    draw();
    body.appendChild(box);
    body.appendChild(pager);
  };

  // ---- Elenco stati ----
  renderers.statuslist = function (body, data, ctx) {
    var grid = el('div', 'dbm-agents');
    data.values.forEach(function (v) {
      var item = el('div', 'dbm-agent');
      var info = el('div', 'dbm-agent-info');
      var av = el('div', 'dbm-agent-avatar'); av.appendChild(icon(v.icon || 'smarttoy'));
      var t = el('div');
      t.appendChild(el('div', 'dbm-agent-name', v.label));
      if (v.description) { t.appendChild(el('div', 'dbm-agent-role', v.description)); }
      info.appendChild(av); info.appendChild(t);
      var active = ((v.format && v.format.color) || 'success') === 'success';
      item.appendChild(info);
      item.appendChild(el('span', 'dbm-status ' + (active ? 'dbm-status-active' : 'dbm-status-inactive'), valueText(v) || (active ? 'Attivo' : 'Non attivo')));
      clickable(item, v, ctx);
      grid.appendChild(item);
    });
    body.appendChild(grid);
  };

  // ---- Banner di testata ----
  renderers.hero = function (body, data, ctx) {
    var hero = el('div', 'dbm-hero dbm-up');
    var left = el('div');
    var h = el('h1');
    if (data.icon) { h.appendChild(icon(data.icon, 'dbm-hero-icon')); }
    h.appendChild(document.createTextNode(data.title || ''));
    left.appendChild(h);
    if (data.subtitle) { left.appendChild(el('p', null, data.subtitle)); }
    var badges = el('div', 'dbm-badges');
    data.values.forEach(function (v) {
      var b = el('span', 'dbm-badge');
      if (v.pulse) { b.appendChild(el('span', 'dbm-pulse')); } else if (v.icon) { b.appendChild(icon(v.icon)); }
      b.appendChild(document.createTextNode((v.label ? v.label + ' ' : '') + valueText(v)));
      clickable(b, v, ctx);
      badges.appendChild(b);
    });
    left.appendChild(badges);
    hero.appendChild(left);
    body.appendChild(hero);
  };

  var extraNames = [];
  function styleName(s) {
    var names = ['counter', 'list', 'bar', 'line', 'donut', 'progress', 'gauge', 'table', 'kpitile', 'tile', 'quicklink', 'cardlist', 'statuslist', 'hero'].concat(extraNames);
    if (typeof s === 'number') { return names[s] || 'counter'; }
    s = String(s || 'counter').toLowerCase();
    return renderers[s] ? s : 'counter';
  }

  function resolveUrl(base, endpoint) {
    if (/^https?:\/\//i.test(endpoint)) { return endpoint; }
    return (base || '').replace(/\/+$/, '') + (endpoint.charAt(0) === '/' ? '' : '/') + endpoint;
  }

  // Il token di MacbethDashboard (getToken) viaggia SOLO verso l'origine di baseUrl. Un endpoint esterno riceve
  // il token di getEndpointToken (se c'e'), altrimenti nessun header Authorization.
  function sameOrigin(url, base) {
    try {
      var here = root.location ? root.location.href : 'http://localhost/';
      return new URL(url, here).origin === new URL(base || here, here).origin;
    } catch (e) { return false; }
  }

  function tokenFor(url, opts) {
    return sameOrigin(url, opts.baseUrl) ? opts.getToken : (opts.getEndpointToken || null);
  }

  function fetchJson(url, getToken, retried) {
    return Promise.resolve(getToken ? getToken({ forceRefresh: !!retried }) : null).then(function (token) {
      var headers = { Accept: 'application/json' };
      if (token) { headers.Authorization = 'Bearer ' + token; }
      return fetch(url, { headers: headers, credentials: 'same-origin' });
    }).then(function (res) {
      if (res.status === 401 && !retried && getToken) { return fetchJson(url, getToken, true); }
      if (!res.ok) { var err = new Error('HTTP ' + res.status); err.status = res.status; throw err; }
      return res.json();
    });
  }

  function normalize(data) {
    data = data || {};
    data.values = (data.values || []).map(function (v) { v.format = v.format || {}; return v; });
    data.series = (data.series || []).map(function (s) { s.format = s.format || {}; s.points = s.points || []; return s; });
    data.columns = data.columns || [];
    data.rows = data.rows || [];
    return data;
  }

  function Widget(host, opts) {
    var self = this;
    this.host = host;
    this.options = opts;
    this.config = opts.widget;
    this.handlers = {};
    Object.keys(opts.on || {}).forEach(function (evName) { [].concat(opts.on[evName]).forEach(function (fn) { self.on(evName, fn); }); });
    this.timer = null;
    this.data = null;
    this.style = styleName(this.config.style);
    host.classList.add('dbm-widget', 'dbm-w-' + this.style);
    host.style.setProperty('--dbm-span', Math.max(1, Math.min(12, this.config.width || 4)));
    host.innerHTML = '';
    var head = el('header', 'dbm-head');
    this.titleEl = el('h3', 'dbm-title', this.config.title || '');
    var btn = el('button', 'dbm-refresh', '\u21bb');
    btn.type = 'button';
    btn.title = (root.document && root.document.documentElement.lang === 'en') ? 'Refresh' : 'Aggiorna';
    btn.setAttribute('aria-label', btn.title);
    btn.addEventListener('click', function () { self.refresh(); });
    head.appendChild(this.titleEl);
    head.appendChild(btn);
    this.body = el('div', 'dbm-body');
    host.appendChild(head);
    host.appendChild(this.body);
    ['click', 'dblclick', 'contextmenu'].forEach(function (type) {
      host.addEventListener(type, function (e) { self.interact(type, e); }, true);
    });
    host.addEventListener('mouseover', function (e) {
      var d = self.locate(e.target), id = d.node || (d.kind + '|' + (d.key || d.label || ''));
      if (self.hoverId === id) { return; }
      if (self.hoverD) { self.dispatch('leave', self.hoverD, e); }
      self.hoverId = id; self.hoverD = d;
      self.dispatch('enter', d, e);
    }, true);
    host.addEventListener('mouseleave', function (e) {
      if (self.hoverD) { var d = self.hoverD; self.hoverD = null; self.hoverId = null; self.dispatch('leave', d, e); }
    });
    if (typeof ResizeObserver !== 'undefined') {
      var last = 0;
      this.ro = new ResizeObserver(function () {
        var w = self.body.clientWidth;
        if (self.data && Math.abs(w - last) > 24) { last = w; self.draw(); }
      });
      this.ro.observe(this.body);
    }
    this.refresh();
    var secs = this.config.refreshSeconds | 0;
    if (secs > 0) { this.timer = setInterval(function () { self.refresh(); }, secs * 1000); }
  }

  Widget.prototype.on = function (name, fn) {
    (this.handlers[name] = this.handlers[name] || []).push(fn);
    return this;
  };

  Widget.prototype.off = function (name, fn) {
    var list = this.handlers[name] || [];
    this.handlers[name] = fn ? list.filter(function (f) { return f !== fn; }) : [];
    return this;
  };

  Widget.prototype.emit = function (name, detail) {
    detail = detail || {};
    detail.widgetId = this.config.id;
    detail.title = this.config.title;
    detail.style = this.style;
    var lists = [this.handlers[name], this.handlers['*'], globalHandlers[name], globalHandlers['*']];
    lists.forEach(function (list) {
      (list || []).slice().forEach(function (fn) { try { fn(detail, name); } catch (e) { if (root.console) { root.console.error(e); } } });
    });
    this.host.dispatchEvent(new CustomEvent('dbm:' + name, { detail: detail, bubbles: true }));
  };

  // ---- Registrazione di un elemento disegnato e arricchimento con i dati personalizzati del JSON ----
  function byKey(list, key) {
    var i, l = list || [];
    for (i = 0; i < l.length; i++) { if (l[i].key !== undefined && l[i].key !== null && l[i].key === key) { return l[i]; } }
    for (i = 0; i < l.length; i++) { if (l[i].label === key || l[i].title === key || l[i].name === key) { return l[i]; } }
    return null;
  }

  // Trova nel modello l'elemento descritto da `d` (valore, punto, serie, voce o sezione di card).
  Widget.prototype.source = function (d) {
    var data = this.data || { values: [], series: [] }, se, p, v, sec, it, i;
    if (d.series !== undefined && d.series !== null) {
      se = null;
      for (i = 0; i < data.series.length; i++) { if (data.series[i].name === d.series) { se = data.series[i]; break; } }
      if (se) {
        p = null;
        for (i = 0; i < se.points.length; i++) { if ((se.points[i].key || se.points[i].label) === d.key || se.points[i].label === d.label) { p = se.points[i]; d.index = i; break; } }
        return p ? { src: p, kind: 'point', series: se } : { src: se, kind: 'series' };
      }
    }
    if (d.parentKey !== undefined && d.parentKey !== null) {
      v = byKey(data.values, d.parentKey);
      if (v) {
        sec = null;
        (v.sections || []).forEach(function (x) { if ((x.key || x.title) === d.section) { sec = x; } });
        if (sec) {
          it = null;
          (sec.items || []).forEach(function (x, ix) { if ((x.key || x.label) === d.key) { it = x; d.index = ix; } });
          return it ? { src: it, kind: 'item', parent: sec } : { src: sec, kind: 'section', parent: v };
        }
        return { src: v, kind: 'card' };
      }
    }
    v = byKey(data.values, d.key);
    if (v) { d.index = data.values.indexOf(v); return { src: v, kind: 'value' }; }
    return null;
  };

  // Unisce al dettaglio i campi dell'elemento del modello: description, url, action, actions, data.
  Widget.prototype.enrich = function (d) {
    var found = this.source(d), src = found ? found.src : null;
    if (src) {
      ['description', 'url', 'action', 'actions', 'data'].forEach(function (f) {
        if ((d[f] === undefined || d[f] === null) && src[f] !== undefined && src[f] !== null) { d[f] = src[f]; }
      });
      d.source = src;
      if (found.series) { d.seriesSource = found.series; }
    }
    d.kind = d.kind || (found ? (found.kind === 'value' ? (STYLE_KIND[this.style] || 'value') : found.kind) : (d.series ? 'point' : (STYLE_KIND[this.style] || 'value')));
    return d;
  };

  Widget.prototype.bind = function (node, detail) {
    var d = this.enrich(detail);
    if (BOUND) { BOUND.set(node, d); }
    node.classList.add('dbm-clickable');
    if (d.description && node.namespaceURI !== 'http://www.w3.org/2000/svg' && !node.title) { node.title = d.description; }
  };

  function partOf(target, stop) {
    var n = target;
    while (n && n.nodeType === 1) {
      var cls = (n.getAttribute && n.getAttribute('class')) || '';
      for (var i = 0; i < PARTS.length; i++) { if (PARTS[i][1].test(cls)) { return PARTS[i][0]; } }
      if (n === stop) { break; }
      n = n.parentNode;
    }
    return 'body';
  }

  function plain(d) { var o = {}; for (var k in d) { if (Object.prototype.hasOwnProperty.call(d, k)) { o[k] = d[k]; } } return o; }

  function closest(node, re, stop) {
    while (node && node.nodeType === 1 && node !== stop) {
      var cls = (node.getAttribute && node.getAttribute('class')) || '';
      if (re.test(cls)) { return node; }
      node = node.parentNode;
    }
    return null;
  }

  // Determina l'elemento colpito da un evento: elemento registrato, legenda, etichetta d'asse, titolo o contenitore.
  Widget.prototype.locate = function (target) {
    var node = target, found = null, d;
    while (node && node !== this.host) { if (BOUND && BOUND.has(node)) { found = node; break; } node = node.parentNode; }
    if (found) {
      d = plain(BOUND.get(found));
      d.part = partOf(target, found);
      Object.defineProperty(d, 'node', { value: found, enumerable: false, writable: true });
      return d;
    }
    var data = this.data || { values: [], series: [] }, self = this, text;
    var leg = closest(target, /(dbm-legend-item|dbm-m-pill|dbm-m-flowpill|dbm-m-dlrow)/, this.host);
    if (leg) {
      text = (leg.textContent || '').replace(/\s+/g, ' ').trim();
      d = { kind: 'legend', label: text, part: 'legend' };
      var hit = null;
      data.series.forEach(function (se) { if (!hit && se.name && text.indexOf(se.name) === 0) { hit = { src: se }; } });
      if (!hit) { data.series.forEach(function (se) { se.points.forEach(function (p) { if (!hit && text.indexOf(p.label) === 0) { hit = { src: p, se: se }; } }); }); }
      if (hit) { d.key = hit.src.key || hit.src.name || hit.src.label; d.series = hit.se ? hit.se.name : hit.src.name; this.enrich(d); d.kind = 'legend'; }
      Object.defineProperty(d, 'node', { value: leg, enumerable: false, writable: true });
      return d;
    }
    if (target.nodeType === 1 && target.tagName && target.tagName.toLowerCase() === 'text' && /axis/.test(target.getAttribute('class') || '')) {
      text = (target.textContent || '').replace('\u2026', '');
      d = { kind: 'axis-label', label: target.textContent, part: 'label' };
      var pt = null, sr = null;
      data.series.forEach(function (se) { se.points.forEach(function (p) { if (!pt && p.label && (p.label === target.textContent || (text && p.label.indexOf(text) === 0))) { pt = p; sr = se; } }); });
      if (pt) { d.key = pt.key || pt.label; d.series = sr.name; this.enrich(d); d.kind = 'axis-label'; }
      Object.defineProperty(d, 'node', { value: target, enumerable: false, writable: true });
      return d;
    }
    var isTitle = !!closest(target, /dbm-title/, this.host);
    var src = this.data || {}, cfg = this.config || {};
    d = {
      kind: isTitle ? 'title' : 'container', key: cfg.id, label: this.titleEl.textContent, part: isTitle ? 'label' : 'body',
      description: cfg.description || src.description, url: cfg.url || src.url,
      action: cfg.action || src.action, actions: cfg.actions || src.actions, data: cfg.data !== undefined && cfg.actions === undefined && cfg.endpoint === undefined ? undefined : (src.data || cfg.meta)
    };
    Object.defineProperty(d, 'node', { value: this.host, enumerable: false, writable: true });
    return d;
  };

  var LEGACY_CLICK = { point: 1, row: 1, tile: 1, card: 1, item: 1, section: 1, value: 1 };

  // Emette gli eventi di un'interazione: element-<tipo>, <genere>-<tipo>, <parte>-<tipo> e il legacy `click`.
  Widget.prototype.dispatch = function (type, d, native) {
    var self = this, names = ['element-' + type, d.kind + '-' + type];
    if (d.part && d.part !== 'body') { names.push(d.part + '-' + type); }
    if (type === 'click' && LEGACY_CLICK[d.kind]) { names.push('click'); }
    if (d.kind === 'cell' && d.rowKey !== undefined) { names.push('row-' + type); }
    d.event = type;
    Object.defineProperty(d, 'originalEvent', { value: native, enumerable: false, writable: true, configurable: true });
    d.defaultPrevented = false;
    d.preventDefault = function () { d.defaultPrevented = true; };
    names.filter(function (n, i) { return names.indexOf(n) === i; }).forEach(function (n) { self.emit(n, d); });
    this.runAction(d, type);
  };

  // Esegue l'azione dichiarata nel JSON per quell'evento: actions[<tipo>] oppure, per il click, `action`.
  Widget.prototype.runAction = function (d, type) {
    var a = (d.actions && d.actions[type]) || (type === 'click' ? d.action : null);
    if (!a) { return; }
    var detail = { action: a, name: a.name, url: a.url, target: a.target, payload: a.payload, element: d, event: type, defaultPrevented: false };
    detail.preventDefault = function () { detail.defaultPrevented = true; };
    var fn = (this.options.actions && this.options.actions[a.name]) || actionRegistry[a.name];
    this.emit('action', detail);
    if (fn) { try { fn(detail); } catch (e) { if (root.console) { root.console.error(e); } } }
    if (a.url && /^_(self|blank)$/.test(a.target || '') && !detail.defaultPrevented && !d.defaultPrevented && root.open) { root.open(a.url, a.target); }
  };

  Widget.prototype.interact = function (type, evt) {
    if (evt.target && evt.target.closest && evt.target.closest('.dbm-refresh')) { return; }
    this.dispatch(type, this.locate(evt.target), evt);
  };

  Widget.prototype.refresh = function () {
    var self = this;
    this.host.classList.add('dbm-loading');
    this.host.classList.remove('dbm-error');
    this.emit('loading', {});
    this.emit('refresh', {});
    var url = this.config.data ? null : resolveUrl(this.options.baseUrl, this.config.endpoint);
    // `config.data`: risposta KPI già disponibile (demo, anteprima, rendering lato host): nessuna chiamata di rete.
    var source = this.config.data ? Promise.resolve(JSON.parse(JSON.stringify(this.config.data))) : fetchJson(url, tokenFor(url, this.options));
    return source.then(function (data) {
      self.data = normalize(data);
      self.draw();
      self.host.classList.remove('dbm-loading');
      self.emit('loaded', { data: self.data });
    }).catch(function (err) {
      self.host.classList.remove('dbm-loading');
      self.host.classList.add('dbm-error');
      self.body.innerHTML = '';
      self.body.appendChild(el('div', 'dbm-fail', err.status === 401 || err.status === 403 ? 'Accesso non consentito (' + err.status + ')' : 'Dati non disponibili'));
      self.emit('error', { message: err.message, status: err.status || 0, url: url });
    });
  };

  Widget.prototype.draw = function () {
    var self = this;
    this.body.innerHTML = '';
    if (this.data.title && !this.config.title) { this.titleEl.textContent = this.data.title; }
    var hasData = this.data.values.length || this.data.series.length || this.data.rows.length || (this.config.rows && this.config.rows.length) || (this.style === 'hero' && this.data.title);
    if (!hasData) { return emptyState(this.body, this.config.emptyText); }
    renderers[this.style](this.body, this.data, {
      config: self.config,
      emit: function (name, detail) { self.emit(name, detail); },
      bind: function (node, detail) { self.bind(node, detail); },
      click: function (detail) { self.dispatch('click', self.enrich(detail), null); },
      toggle: function (detail) { self.emit('toggle', detail); }
    });
  };

  Widget.prototype.destroy = function () {
    if (this.timer) { clearInterval(this.timer); }
    if (this.ro) { this.ro.disconnect(); }
    this.host.innerHTML = '';
    this.host.classList.remove('dbm-widget', 'dbm-loading', 'dbm-error');
  };

  function merge(opts) {
    var o = {};
    for (var k in defaults) { o[k] = defaults[k]; }
    for (var j in (opts || {})) { if (opts[j] !== undefined) { o[j] = opts[j]; } }
    return o;
  }

  function mount(host, opts) {
    return new Widget(host, merge(opts));
  }

  function mountArea(container, areaId, opts) {
    opts = merge(opts);
    var ctrl = { widgets: [], handlers: [], container: container };
    ctrl.on = function (name, fn) {
      ctrl.handlers.push([name, fn]);
      ctrl.widgets.forEach(function (w) { w.on(name, fn); });
      return ctrl;
    };
    ctrl.refresh = function () { return Promise.all(ctrl.widgets.map(function (w) { return w.refresh(); })); };
    ctrl.destroy = function () { ctrl.widgets.forEach(function (w) { w.destroy(); }); ctrl.widgets = []; container.innerHTML = ''; };
    container.classList.add('dbm-area');
    container.innerHTML = '';
    var status = el('div', 'dbm-empty', 'Caricamento\u2026');
    container.appendChild(status);
    ctrl.ready = fetchJson(resolveUrl(opts.baseUrl, '/api/v1/areas/' + encodeURIComponent(areaId)), opts.getToken).then(function (detail) {
      container.innerHTML = '';
      if (opts.showTitle !== false) { container.appendChild(el('h2', 'dbm-area-title', detail.area.title)); }
      var grid = el('div', 'dbm-grid-12');
      container.appendChild(grid);
      detail.widgets.filter(function (w) { return w.isActive; }).sort(function (a, b) { return a.sortOrder - b.sortOrder; }).forEach(function (cfg) {
        var host = el('section');
        grid.appendChild(host);
        var w = new Widget(host, { baseUrl: opts.baseUrl, getToken: opts.getToken, on: opts.on, actions: opts.actions, widget: cfg });
        ctrl.handlers.forEach(function (h) { w.on(h[0], h[1]); });
        ctrl.widgets.push(w);
      });
      return ctrl;
    }).catch(function (err) {
      container.innerHTML = '';
      container.appendChild(el('div', 'dbm-fail', 'Area non disponibile'));
      container.dispatchEvent(new CustomEvent('dbm:error', { detail: { message: err.message, status: err.status || 0 }, bubbles: true }));
      return ctrl;
    });
    return ctrl;
  }


  // Dashboard completa da un modello JSON:
  // { title, sections: [ { title, widgets: [ { title, style, width, endpoint | data, refreshSeconds } ] } ] }
  function render(container, model, opts) {
    opts = merge(opts);
    var ctrl = { widgets: [], handlers: [], container: container, model: model };
    ctrl.on = function (name, fn) { ctrl.handlers.push([name, fn]); ctrl.widgets.forEach(function (w) { w.on(name, fn); }); return ctrl; };
    ctrl.refresh = function () { return Promise.all(ctrl.widgets.map(function (w) { return w.refresh(); })); };
    ctrl.destroy = function () { ctrl.widgets.forEach(function (w) { w.destroy(); }); ctrl.widgets = []; container.innerHTML = ''; };
    container.classList.add('dbm-area', 'dbm-dash');
    container.innerHTML = '';
    if (model.title) { container.appendChild(el('h2', 'dbm-dash-title', model.title)); }
    (model.sections || []).forEach(function (sec, si) {
      if (sec.title) { container.appendChild(el('div', 'dbm-sec', sec.title)); }
      var grid = el('div', 'dbm-grid-12');
      container.appendChild(grid);
      (sec.widgets || []).forEach(function (cfg, wi) {
        if (cfg.isActive === false) { return; }
        var host = el('section');
        grid.appendChild(host);
        if (!cfg.id) { cfg.id = 's' + si + '-w' + wi; }
        var w = new Widget(host, { baseUrl: opts.baseUrl, getToken: opts.getToken, on: opts.on, actions: opts.actions, widget: cfg });
        ctrl.handlers.forEach(function (h) { w.on(h[0], h[1]); });
        ctrl.widgets.push(w);
      });
    });
    return ctrl;
  }

  function autoInit() {
    var nodes = document.querySelectorAll('[data-dbm-area]');
    Array.prototype.forEach.call(nodes, function (n) {
      if (n.__dbm) { return; }
      n.__dbm = mountArea(n, n.getAttribute('data-dbm-area'), { baseUrl: n.getAttribute('data-dbm-base-url') || undefined });
    });
  }

  root.MacbethDashboard = {
    version: '1.0.0',
    configure: function (opts) { for (var k in opts) { defaults[k] = opts[k]; } return root.MacbethDashboard; },
    mount: mount,
    mountArea: mountArea,
    render: render,
    format: fmt,
    styles: Object.keys(renderers),
    // Punto di estensione: altri file (es. modern-charts.js) aggiungono stili senza modificare quelli esistenti.
    // `order` e' la posizione dello stile nell'enum WidgetStyle (valore numerico inviato dall'API).
    // Gestori globali (tutti i widget della pagina) e azioni dichiarate nel JSON.
    on: function (name, fn) { (globalHandlers[name] = globalHandlers[name] || []).push(fn); return root.MacbethDashboard; },
    off: function (name, fn) { globalHandlers[name] = fn ? (globalHandlers[name] || []).filter(function (f) { return f !== fn; }) : []; return root.MacbethDashboard; },
    actions: { register: function (name, fn) { actionRegistry[name] = fn; return root.MacbethDashboard; }, unregister: function (name) { delete actionRegistry[name]; } },
    registerStyle: function (name, order, fn) {
      renderers[name] = fn;
      if (order !== null && order !== undefined) { extraNames[order - 14] = name; }
      root.MacbethDashboard.styles = Object.keys(renderers);
    },
    kit: {
      el: el, svg: svg, fmt: fmt, shortNum: shortNum, niceMax: niceMax, Tooltip: Tooltip, legend: legend,
      emptyState: emptyState, icon: icon, hasIcon: hasIcon, seriesOf: seriesOf, chartSize: chartSize, smoothPath: smoothPath, valueText: valueText
    }
  };

  if (typeof document !== 'undefined') {
    if (document.readyState === 'loading') { document.addEventListener('DOMContentLoaded', autoInit); } else { autoInit(); }
  }
})(typeof window !== 'undefined' ? window : this);