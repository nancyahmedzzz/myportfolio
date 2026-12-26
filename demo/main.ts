import { Card3D } from '../src/app/shared/card3d/card3d';

const host = document.getElementById('stage') as HTMLElement;
const card = new Card3D(host, {
  frontTexture: './card-front.jpg',
  backTexture: './card-back.png',
  onFlip: () => {
    (window as unknown as { __flips: number }).__flips = ((window as unknown as { __flips?: number }).__flips ?? 0) + 1;
  },
});
(window as unknown as { __card: Card3D }).__card = card;
