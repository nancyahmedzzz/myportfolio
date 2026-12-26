import * as THREE from 'three';

/** Physical size of the badge in scene units. */
const CARD_W = 2.4;
const CARD_H = 3.5;
const CARD_T = 0.06;
const ROPE_SEGMENTS = 9;
const ROPE_LENGTH = 1.58;
const GRAVITY = -9.6;
const ROPE_DAMPING = 0.9975;
const CONSTRAINT_PASSES = 10;
const FLIP_MS = 620;
const CLICK_SLOP_PX = 6;
/** How long a press has to last before it counts as a hold rather than a click. */
const HOLD_MS = 220;
/** How strongly sideways travel of the badge spins it about its own axis. */
const TURN_COUPLE = 0.55;
/** How strongly the badge is drawn back to its slow idle arc. */
const IDLE_PULL = 0.012;

export interface Card3DOptions {
  frontTexture: string;
  backTexture: string;
  onFlip?: () => void;
}

interface PointerState {
  id: number;
  startX: number;
  startY: number;
  dragging: boolean;
  grabOffset: any;
}

/**
 * Three.js lanyard badge.
 *
 * The strap is a rope of point masses (Verlet) pinned at the bracket; the card
 * hangs from its end and takes its tilt from the rope, so it trails and
 * overshoots like a real object. Dragging moves the rope end directly and
 * letting go hands the momentum back. A click, not a drag, turns the card over.
 */
export class Card3D {
  private readonly renderer: any;
  private readonly scene = new THREE.Scene();
  private readonly camera: any;
  private readonly card = new THREE.Group();
  private readonly ropePoints: any[] = [];
  private readonly ropePrev: any[] = [];
  private readonly strap: any;
  private readonly strapGeometry: any;
  private readonly clock = new THREE.Clock();
  private readonly host: HTMLElement;
  private readonly options: Card3DOptions;
  private readonly disposables: { dispose: () => void }[] = [];
  private readonly resizeObserver: ResizeObserver;
  private pointer: PointerState | null = null;
  private frame = 0;
  private readonly anchor = new THREE.Vector3(0, 2.35, 0);
  private flipFrom = 0;
  private flipTo = 0;
  private flipStartedAt = 0;
  /** Yaw of the badge about its own vertical axis, in radians. */
  private turn = 0;
  private turnVel = 0;
  private turnTarget: number | null = null;
  private lastEndX = 0;
  private lastPointerX = 0;
  private lastPointerY = 0;
  private pressStartedAt = 0;
  private pressTimer = 0;
  private holding = false;
  private silencePagePress: ((event: Event) => void) | null = null;
  private audio: AudioContext | null = null;
  /** Steps left before the rope is considered settled; it hangs still on load. */
  private settleSteps = 140;
  private readonly tmp = new THREE.Vector3();
  private readonly tmp2 = new THREE.Vector3();
  private readonly raycaster = new THREE.Raycaster();

  constructor(host: HTMLElement, options: Card3DOptions) {
    this.host = host;
    this.options = options;

    this.renderer = new THREE.WebGLRenderer({ antialias: true, alpha: true });
    this.renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2));
    this.renderer.outputColorSpace = THREE.SRGBColorSpace;
    this.renderer.toneMapping = THREE.ACESFilmicToneMapping;
    this.renderer.toneMappingExposure = 1.05;
    const canvas = this.renderer.domElement;
    canvas.style.display = 'block';
    canvas.style.width = '100%';
    canvas.style.height = '100%';
    canvas.style.touchAction = 'none';
    canvas.style.cursor = 'grab';
    host.appendChild(canvas);

    this.camera = new THREE.PerspectiveCamera(26.5, 1, 0.1, 100);
    this.camera.position.set(0, 0, 11);
    this.camera.lookAt(0, -0.2, 0);

    const ambient = new THREE.AmbientLight(0xffffff, 0.9);
    const key = new THREE.DirectionalLight(0xffffff, 2.1);
    key.position.set(-3.2, 4.5, 6);
    const rim = new THREE.DirectionalLight(0x8fd6ff, 1.2);
    rim.position.set(4.5, -1.5, -4);
    const fill = new THREE.DirectionalLight(0xffe9cf, 0.7);
    fill.position.set(3.5, 2.5, 3.5);
    this.scene.add(ambient, key, rim, fill);

    const loader = new THREE.TextureLoader();
    const front = loader.load(options.frontTexture);
    const back = loader.load(options.backTexture);
    for (const tex of [front, back]) {
      tex.colorSpace = THREE.SRGBColorSpace;
      tex.anisotropy = this.renderer.capabilities.getMaxAnisotropy();
      this.disposables.push(tex);
    }

    const edge = new THREE.MeshStandardMaterial({ color: 0xe9e4d6, roughness: 0.72, metalness: 0.05 });
    const faceFront = new THREE.MeshStandardMaterial({ map: front, roughness: 0.42, metalness: 0.12 });
    const faceBack = new THREE.MeshStandardMaterial({ map: back, roughness: 0.46, metalness: 0.1 });
    this.disposables.push(edge, faceFront, faceBack);

    const geometry = new THREE.BoxGeometry(CARD_W, CARD_H, CARD_T);
    this.disposables.push(geometry);
    const mesh = new THREE.Mesh(geometry, [edge, edge, edge, edge, faceFront, faceBack]);
    this.card.add(mesh);
    this.scene.add(this.card);

    for (let i = 0; i <= ROPE_SEGMENTS; i += 1) {
      const t = i / ROPE_SEGMENTS;
      const point = new THREE.Vector3(this.anchor.x, this.anchor.y - t * ROPE_LENGTH, this.anchor.z);
      this.ropePoints.push(point);
      this.ropePrev.push(point.clone());
    }

    this.strapGeometry = new THREE.BufferGeometry();
    this.strapGeometry.setAttribute(
      'position',
      new THREE.BufferAttribute(new Float32Array((ROPE_SEGMENTS + 1) * 2 * 3), 3)
    );
    this.strapGeometry.setAttribute(
      'uv',
      new THREE.BufferAttribute(new Float32Array((ROPE_SEGMENTS + 1) * 2 * 2), 2)
    );
    const strapTexture = loader.load('./data/card-strap.png');
    strapTexture.colorSpace = THREE.SRGBColorSpace;
    strapTexture.flipY = false;
    strapTexture.anisotropy = this.renderer.capabilities.getMaxAnisotropy();
    this.disposables.push(strapTexture);
    const strapMaterial = new THREE.MeshStandardMaterial({
      map: strapTexture,
      transparent: true,
      alphaTest: 0.04,
      roughness: 0.8,
      metalness: 0.15,
      side: THREE.DoubleSide,
    });
    this.disposables.push(strapMaterial);
    this.strap = new THREE.Mesh(this.strapGeometry, strapMaterial);
    this.scene.add(this.strap);

    this.resizeObserver = new ResizeObserver(() => this.resize());
    this.resizeObserver.observe(host);
    this.resize();

    // The page ticks on every press; the badge answers with its own, heavier
    // thock, so a press on the card makes one sound and not two.
    this.silencePagePress = (event: Event): void => {
      if (event.target === canvas) event.stopPropagation();
    };
    window.addEventListener('pointerdown', this.silencePagePress, { capture: true });
    canvas.addEventListener('pointerdown', this.onPointerDown);
    canvas.addEventListener('pointermove', this.onPointerMove);
    canvas.addEventListener('pointerup', this.onPointerUp);
    canvas.addEventListener('pointercancel', this.onPointerUp);

    this.loop();
  }

  /** Current transform, for tests and measurement. */
  getState(): { x: number; y: number; tilt: number; flip: number } {
    return {
      x: this.card.position.x,
      y: this.card.position.y,
      tilt: this.card.rotation.z,
      flip: this.card.rotation.y,
    };
  }

  /** A low, short thock: the badge's own sound, distinct from the page tick. */
  private thock(): void {
    try {
      const Ctor =
        window.AudioContext ??
        (window as unknown as { webkitAudioContext?: typeof AudioContext }).webkitAudioContext;
      if (!Ctor) return;
      if (!this.audio) this.audio = new Ctor();
      const context = this.audio;
      if (context.state === 'suspended') void context.resume();
      const now = context.currentTime;
      const osc = context.createOscillator();
      const gain = context.createGain();
      osc.type = 'sine';
      osc.frequency.setValueAtTime(190, now);
      osc.frequency.exponentialRampToValueAtTime(70, now + 0.16);
      gain.gain.setValueAtTime(0.0001, now);
      gain.gain.exponentialRampToValueAtTime(0.16, now + 0.008);
      gain.gain.exponentialRampToValueAtTime(0.0001, now + 0.2);
      osc.connect(gain);
      gain.connect(context.destination);
      osc.start(now);
      osc.stop(now + 0.22);
    } catch {
      /* audio is a nicety, never a failure */
    }
  }

  dispose(): void {
    cancelAnimationFrame(this.frame);
    this.resizeObserver.disconnect();
    const canvas = this.renderer.domElement;
    if (this.silencePagePress) {
      window.removeEventListener('pointerdown', this.silencePagePress, { capture: true });
      this.silencePagePress = null;
    }
    canvas.removeEventListener('pointerdown', this.onPointerDown);
    canvas.removeEventListener('pointermove', this.onPointerMove);
    canvas.removeEventListener('pointerup', this.onPointerUp);
    canvas.removeEventListener('pointercancel', this.onPointerUp);
    for (const item of this.disposables) item.dispose();
    this.renderer.dispose();
    canvas.remove();
  }

  private resize(): void {
    const width = Math.max(1, this.host.clientWidth);
    const height = Math.max(1, this.host.clientHeight);
    this.renderer.setSize(width, height, false);
    this.camera.aspect = width / height;
    this.camera.updateProjectionMatrix();
  }

  private readonly onPointerDown = (event: PointerEvent): void => {
    const hit = this.pick(event);
    if (!hit) return;
    this.renderer.domElement.setPointerCapture(event.pointerId);
    this.renderer.domElement.style.cursor = 'grabbing';
    this.pointer = {
      id: event.pointerId,
      startX: event.clientX,
      startY: event.clientY,
      dragging: true,
      grabOffset: hit.point.clone().sub(this.card.position),
    };
    this.pressStartedAt = performance.now();
    this.lastPointerX = event.clientX;
    this.lastPointerY = event.clientY;
    this.holding = false;
    window.clearTimeout(this.pressTimer);
    this.pressTimer = window.setTimeout(() => {
      if (!this.pointer?.dragging) return;
      const state = this.pointer;
      if (Math.hypot(this.lastPointerX - state.startX, this.lastPointerY - state.startY) >= CLICK_SLOP_PX) return;
      this.holding = true;
      this.showBack();
    }, HOLD_MS);
  };

  private readonly onPointerMove = (event: PointerEvent): void => {
    const state = this.pointer;
    if (!state || state.id !== event.pointerId) return;
    this.lastPointerX = event.clientX;
    this.lastPointerY = event.clientY;
    const target = this.worldPointAtCardDepth(event.clientX, event.clientY);
    const end = this.ropePoints[ROPE_SEGMENTS];
    const prev = this.ropePrev[ROPE_SEGMENTS];
    prev.copy(end);
    end.copy(target).sub(state.grabOffset).add(this.tmp2.set(0, CARD_H / 2, 0));
  };

  private readonly onPointerUp = (event: PointerEvent): void => {
    const state = this.pointer;
    if (!state || state.id !== event.pointerId) return;
    const moved = Math.hypot(event.clientX - state.startX, event.clientY - state.startY);
    window.clearTimeout(this.pressTimer);
    this.pointer = null;
    this.renderer.domElement.style.cursor = 'grab';
    if (this.holding) {
      this.holding = false;
      this.showFace();
      return;
    }
    if (moved < CLICK_SLOP_PX) this.flip();
  };

  private pick(event: PointerEvent): any {
    const ndc = this.ndc(event.clientX, event.clientY);
    this.raycaster.setFromCamera(ndc, this.camera);
    const hits = this.raycaster.intersectObject(this.card, true);
    return hits.length ? hits[0] : null;
  }

  private ndc(clientX: number, clientY: number): any {
    const rect = this.renderer.domElement.getBoundingClientRect();
    return new THREE.Vector2(
      ((clientX - rect.left) / rect.width) * 2 - 1,
      -((clientY - rect.top) / rect.height) * 2 + 1
    );
  }

  private worldPointAtCardDepth(clientX: number, clientY: number): any {
    const point = new THREE.Vector3(this.ndc(clientX, clientY).x, this.ndc(clientX, clientY).y, 0.5);
    point.unproject(this.camera);
    const dir = point.sub(this.camera.position).normalize();
    const distance = (this.card.position.z - this.camera.position.z) / dir.z;
    return this.camera.position.clone().addScaledVector(dir, distance);
  }

  private flip(): void {
    const face = Math.round(this.turn / Math.PI);
    const target = (Math.abs(face) % 2 === 0 ? face + 1 : face) * Math.PI;
    this.turnTarget = target;
    this.flipFrom = this.card.rotation.y;
    this.flipTo = target;
    this.flipStartedAt = performance.now();
    this.thock();
  }

  /** Turn the badge so its back faces the visitor, and keep it there. */
  private showBack(): void {
    const face = Math.round(this.turn / Math.PI);
    const target = (Math.abs(face) % 2 === 0 ? face + 1 : face) * Math.PI;
    this.turnTarget = target;
    this.flipStartedAt = 0;
    this.thock();
  }

  /** Turn the badge back to its face after a hold is released. */
  private showFace(): void {
    const face = Math.round(this.turn / Math.PI);
    const target = (Math.abs(face) % 2 === 0 ? face : face - 1) * Math.PI;
    this.turnTarget = target;
  }

  private step(dt: number): void {
    const dragging = !!this.pointer?.dragging;
    if (this.settleSteps > 0 && !dragging) this.settleSteps -= 1;

    for (let i = 1; i <= ROPE_SEGMENTS; i += 1) {
      const point = this.ropePoints[i];
      const prev = this.ropePrev[i];
      if (dragging && i === ROPE_SEGMENTS) continue;
      const damping = this.settleSteps > 0 ? 0.84 : ROPE_DAMPING;
      this.tmp.copy(point).sub(prev).multiplyScalar(damping);
      prev.copy(point);
      point.add(this.tmp);
      point.y += GRAVITY * dt * dt;
    }

    const segment = ROPE_LENGTH / ROPE_SEGMENTS;
    for (let pass = 0; pass < CONSTRAINT_PASSES; pass += 1) {
      for (let i = 1; i <= ROPE_SEGMENTS; i += 1) {
        const a = this.ropePoints[i - 1];
        const b = this.ropePoints[i];
        const delta = this.tmp.copy(b).sub(a);
        const distance = delta.length() || 1e-6;
        const correction = (distance - segment) / distance;
        if (i - 1 === 0) {
          b.addScaledVector(delta, -correction);
        } else {
          a.addScaledVector(delta, correction * 0.5);
          b.addScaledVector(delta, -correction * 0.5);
        }
      }
      this.ropePoints[0].copy(this.anchor);
    }

    // Idle life: a lanyard badge never sits still. A slow arc that changes
    // period and amplitude so it never reads as a loop, plus a little sideways
    // push so the strap twists and the card turns on its own axis. A drag takes
    // over completely, and the idle arc picks up wherever the drag left it.
    if (!dragging) {
      const now = performance.now() / 1000;
      const arc =
        Math.sin(now * 0.63) * 0.115 +
        Math.sin(now * 1.07 + 1.4) * 0.045 +
        Math.sin(now * 0.29 + 2.6) * 0.03;
      const endPoint = this.ropePoints[ROPE_SEGMENTS];
      endPoint.x += (arc - endPoint.x) * IDLE_PULL;
      this.ropePoints[ROPE_SEGMENTS - 1].z += Math.sin(now * 0.47 + 0.8) * 0.0009;
    }

    const attach = this.ropePoints[ROPE_SEGMENTS];
    const direction = this.tmp.copy(attach).sub(this.ropePoints[ROPE_SEGMENTS - 1]).normalize();
    this.card.position.set(attach.x, attach.y - CARD_H / 2, attach.z);

    const tilt = Math.atan2(direction.x, -direction.y);

    // The swing drives the spin: a badge on a lanyard turns as it travels, so
    // the face, the edge, the back and the edge come round in turn.
    const endX = attach.x;
    const lateral = (endX - this.lastEndX) / Math.max(dt, 1e-4);
    this.lastEndX = endX;

    if (this.turnTarget !== null) {
      const delta = this.turnTarget - this.turn;
      this.turn += delta * 0.14;
      this.turnVel = 0;
      if (Math.abs(delta) < 0.012) {
        this.turn = this.turnTarget;
        this.turnTarget = null;
      }
    } else {
      this.turnVel += -lateral * TURN_COUPLE * dt;
      this.turnVel *= 0.985;
      this.turn += this.turnVel * dt;
      if (Math.abs(this.turnVel) < 0.35 && Math.abs(this.turn - Math.round(this.turn / Math.PI) * Math.PI) < 0.3) {
        const face = Math.round(this.turn / Math.PI) * Math.PI;
        this.turn += (face - this.turn) * 0.02;
        this.turnVel *= 0.86;
        if (Math.abs(face - this.turn) < 0.006) this.turn = face;
      }
    }
    this.card.rotation.y = this.turn;

    if (this.flipStartedAt) {
      const progress = Math.min(1, (performance.now() - this.flipStartedAt) / FLIP_MS);
      if (progress >= 1) this.flipStartedAt = 0;
    }
    this.card.rotation.z += (tilt - this.card.rotation.z) * 0.45;

    this.updateStrap();
  }

  private updateStrap(): void {
    const positions = this.strapGeometry.getAttribute('position') as any;
    const uvs = this.strapGeometry.getAttribute('uv') as any;
    const halfWidth = 0.234;
    const normal = new THREE.Vector3();
    const tangent = new THREE.Vector3();
    for (let i = 0; i <= ROPE_SEGMENTS; i += 1) {
      const point = this.ropePoints[i];
      const next = this.ropePoints[Math.min(i + 1, ROPE_SEGMENTS)];
      const prev = this.ropePoints[Math.max(i - 1, 0)];
      tangent.copy(next).sub(prev).normalize();
      normal.set(-tangent.y, tangent.x, 0).normalize().multiplyScalar(halfWidth);
      positions.setXYZ(i * 2, point.x + normal.x, point.y + normal.y, point.z);
      positions.setXYZ(i * 2 + 1, point.x - normal.x, point.y - normal.y, point.z);
      const v = i / ROPE_SEGMENTS;
      uvs.setXY(i * 2, 0, v);
      uvs.setXY(i * 2 + 1, 1, v);
    }
    positions.needsUpdate = true;
    uvs.needsUpdate = true;
    const index: number[] = [];
    for (let i = 0; i < ROPE_SEGMENTS; i += 1) {
      const a = i * 2;
      index.push(a, a + 1, a + 2, a + 1, a + 3, a + 2);
    }
    this.strapGeometry.setIndex(index);
    this.strapGeometry.computeVertexNormals();
    this.strapGeometry.computeBoundingSphere();
  }

  private readonly loop = (): void => {
    this.frame = requestAnimationFrame(this.loop);
    const dt = Math.min(this.clock.getDelta(), 1 / 30);
    this.step(dt / 2);
    this.step(dt / 2);
    this.renderer.render(this.scene, this.camera);
  };
}
