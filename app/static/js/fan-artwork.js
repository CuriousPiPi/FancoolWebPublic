(function (window) {
  'use strict';

  const bladePath = 'M4.7390546 -20.4582834 A36 36 0 0 0 -19.7034062 -52.1226993 A1 1 0 0 1 -19.7277897 -54.0098539 A57.5 57.5 0 0 1 15.0136233 -55.5053251 A5 5 0 0 1 17.9049967 -53.3964913 A36 36 0 0 1 16.7806576 -12.6257487 A21 21 0 0 0 4.7390546 -20.4582834 Z';
  const padPath = 'M-54 -59 H-40.9511905 A1 1 0 0 1 -40.3744131 -57.1830986 A70 70 0 0 0 -57.1830986 -40.3744131 A1 1 0 0 1 -59 -40.9511905 V-54 A5 5 0 0 1 -54 -59 Z';
  const circlePath = (x, y, r) => `M${x - r} ${y} a${r} ${r} 0 1 0 ${r * 2} 0 a${r} ${r} 0 1 0 ${-r * 2} 0 Z`;
  const roundedSquare = (half, r) => `M${-half + r} ${-half} H${half - r} A${r} ${r} 0 0 1 ${half} ${-half + r} V${half - r} A${r} ${r} 0 0 1 ${half - r} ${half} H${-half + r} A${r} ${r} 0 0 1 ${-half} ${half - r} V${-half + r} A${r} ${r} 0 0 1 ${-half + r} ${-half} Z`;
  let fanLightId = 0;
  function fanArtwork(position = '', logo = false) {
    // Keep the 179-unit footprint while insetting all internal geometry by 5%.
    const scale = (179 / 120) * 0.95;
    const placement = `translate(100 100) scale(${scale})`;
    const frameFace = roundedSquare(59.2, 5.2);
    const outlineInset = 179 / (2 * scale) - 59.2;
    const frameOuter = roundedSquare(59.2 + outlineInset, 5.2 + outlineInset);
    const corners = [[1, 1], [-1, 1], [1, -1], [-1, -1]];
    const holes = corners.map(([x, y]) => circlePath(-52.5 * x, -52.5 * y, 2.5)).join(' ');
    const pads = corners.map(([x, y]) => `<path class="pad" fill-rule="evenodd"
      transform="scale(${x} ${y})" d="${padPath} ${circlePath(-52.5, -52.5, 2.5)}"/>`).join('');
    const blades = Array.from({ length: 7 }, (_, i) =>
      `<path class="blade" d="${bladePath}" transform="rotate(${i * 360 / 7})"/>`).join('');
    const maskBlades = position === 'blade' ? Array.from({ length: 7 }, (_, i) =>
      `<path fill="white" d="${bladePath}" transform="rotate(${i * 360 / 7})"/>`).join('') : '';
    const shape = position === 'blade' ? `<g class="fc-guided-rotor"><g transform="${placement}">${maskBlades}</g></g>`
      : position === 'hub' ? `<g transform="${placement}"><path fill="white" fill-rule="evenodd" d="${circlePath(0, 0, 20.3)} ${circlePath(0, 0, 16.8)}"/></g>`
      : `<g transform="${placement}"><path fill="white" fill-rule="evenodd" d="${frameOuter} ${frameFace}"/></g>`;
    const maskId = position ? `guided-light-${position}-${++fanLightId}` : '';
    const mask = position ? `<defs><mask id="${maskId}" maskUnits="userSpaceOnUse" x="0" y="0" width="200" height="200">${shape}</mask></defs>` : '';
    const light = position ? `<foreignObject class="fc-guided-illuminated" x="0" y="0" width="200" height="200" mask="url(#${maskId})"><div xmlns="http://www.w3.org/1999/xhtml" class="fc-guided-wheel-window"><div class="fc-guided-color-wheel"></div></div></foreignObject>` : '';
    const hub = `<g transform="${placement}"><circle class="hub-outline" r="22.5"/><circle class="hub" r="21.1"/></g>
      ${position === 'hub' ? light : ''}<g transform="${placement}"><circle class="hub-core" r="16"/></g>`;
    return `${mask}<g transform="${placement}">
        <path class="frame" fill-rule="evenodd" d="${frameOuter} ${circlePath(0, 0, 58)} ${holes}"/>
        <path class="interior" fill-rule="evenodd" d="${frameFace} ${circlePath(0, 0, 59)} ${holes}"/>
        <path class="inner" fill-rule="evenodd" d="${circlePath(0, 0, 59)} ${circlePath(0, 0, 58)}"/>
      </g>${position === 'frame' ? light : ''}<g transform="${placement}">${pads}</g>
      <g class="${logo ? 'fc-guided-logo-rotor' : 'fc-guided-rotor'}"><g transform="${placement}">${blades}</g>${logo ? hub : ''}</g>
      ${position === 'blade' ? light : ''}${logo ? '' : hub}`;
  }
  function logoSvg() {
    return `<svg class="fc-guided-logo" viewBox="0 0 200 200" aria-hidden="true">${fanArtwork('', true)}</svg>`;
  }
  window.FanArtwork = { fanArtwork, logoSvg };
})(window);
