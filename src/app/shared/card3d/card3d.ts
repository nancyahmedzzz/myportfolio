import * as THREE from 'three';

/** Physical size of the badge in scene units. */
const CARD_W = 2.4;
const CARD_H = 3.703;
const CARD_T = 0.06;
const ROPE_SEGMENTS = 9;
const ROPE_LENGTH = 1.45;
const GRAVITY = -9.6;
const ROPE_DAMPING = 0.996;
const CONSTRAINT_PASSES = 10;
/** How strongly sideways travel of the badge spins it about its own axis. */
const TURN_COUPLE = 0.55;
/** Sideways reach of the idle sway at the pin, in scene units. */
const SWAY_AMPLITUDE = 0.15;
/** Seconds for the idle sway to die away; the badge settles on its own. */
const SWAY_TAU = 1.35;

export interface Card3DOptions {
  frontTexture: string;
  backTexture: string;
  onFlip?: () => void;
}

/**
 * Three.js lanyard badge.
 *
 * The strap is a rope of point masses (Verlet) pinned at the bracket; the card
 * hangs from its end and takes its tilt from the rope, so it trails and
 * overshoots like a real object. The badge sways gently on its own and settles.
 * There is no dragging: a click turns the card over, and a second click turns
 * it back.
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
  private frame = 0;
  private readonly anchor = new THREE.Vector3(0, 2.35, 0);
  private readonly anchorRest = new THREE.Vector3(0, 2.35, 0);
  /** Live sideways reach of the idle sway; decays to nothing. */
  private swayAmplitude = SWAY_AMPLITUDE;
  private swayTime = 0;
  /** Yaw of the badge about its own vertical axis, in radians. */
  private turn = 0;
  private turnVel = 0;
  private turnTarget: number | null = null;
  private lastEndX = 0;
  /** Steps left before the rope is considered settled; it hangs still on load. */
  private settleSteps = 140;
  private readonly tmp = new THREE.Vector3();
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
    canvas.style.cursor = 'pointer';
    host.appendChild(canvas);

    this.camera = new THREE.PerspectiveCamera(26.5, 1, 0.1, 100);
    this.camera.position.set(0, 0, 10.2);
    this.camera.lookAt(0, -0.3, 0);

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
    const faceFront = new THREE.MeshStandardMaterial({
      map: front,
      roughness: 0.42,
      metalness: 0.12,
      transparent: true,
      alphaTest: 0.5,
    });
    const faceBack = new THREE.MeshStandardMaterial({
      map: back,
      roughness: 0.46,
      metalness: 0.1,
      transparent: true,
      alphaTest: 0.5,
    });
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

    canvas.addEventListener('click', this.onClick);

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

  dispose(): void {
    cancelAnimationFrame(this.frame);
    this.resizeObserver.disconnect();
    const canvas = this.renderer.domElement;
    canvas.removeEventListener('click', this.onClick);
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

  /** A click on the badge turns it over; the next click turns it back. */
  private readonly onClick = (event: MouseEvent): void => {
    if (!this.pick(event)) return;
    this.flip();
  };

  private pick(event: { clientX: number; clientY: number }): any {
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

  private flip(): void {
    // Each click turns the badge on by one face: front to back, back to front.
    const face = Math.round(this.turn / Math.PI);
    const target = (face + 1) * Math.PI;
    this.turnTarget = target;
    // The turn nudges the badge, so it breathes a little as it comes round.
    this.swayAmplitude = Math.max(this.swayAmplitude, SWAY_AMPLITUDE * 0.4);
    this.options.onFlip?.();
  }

  private step(dt: number): void {
    if (this.settleSteps > 0) this.settleSteps -= 1;

    // A breath of motion at the pin so the badge hangs alive rather than
    // frozen, dying away so it comes to rest on its own.
    this.swayTime += dt;
    this.swayAmplitude *= Math.exp(-dt / SWAY_TAU);
    if (this.swayAmplitude < 1e-4) this.swayAmplitude = 0;
    this.anchor.set(
      this.anchorRest.x + Math.sin(this.swayTime * 1.3) * this.swayAmplitude,
      this.anchorRest.y,
      this.anchorRest.z
    );

    for (let i = 1; i <= ROPE_SEGMENTS; i += 1) {
      const point = this.ropePoints[i];
      const prev = this.ropePrev[i];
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
