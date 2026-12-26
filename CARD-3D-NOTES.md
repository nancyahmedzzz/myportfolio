# Card 3D rebuild — work notes

Status: branch created from `main` at `e0a4c28` (old card live again, new CV kept). Nothing built yet.

## Why we are here

The DOM card shipped to main briefly and was reverted the same night. Two real problems:

1. **The back never appeared.** The flip was wired to a *gesture*: the card only turns if you fling it downward or pull it past a distance threshold (`lanyard.directive.ts`, `FLIP_PULL_DISTANCE` / `flungDown`). A normal click did nothing, which is why she could not see the back. On top of that the whole flip is skipped when `prefers-reduced-motion` is set, so on a machine with reduced motion the back can never be reached at all.
2. **The motion read wrong.** The rope was an 8-segment 2D chain with a spring pulling the card back to the ribbon direction, plus a "breeze" that kept it moving while idle. In a real browser it overshoots for 5-7 seconds after a drag and keeps swaying on its own, which reads as floating rather than hanging.

## What this branch will be

A real 3D card, matching the reference (alfari.my.id):

- three.js scene, perspective camera, the card as a rigid body with angular velocity and inertia.
- Strap as a rope of point masses with distance constraints, pinned at the bracket, able to twist about its own axis; the card hangs from the rope end.
- Real lights (key + fill + rim) that move across the card face as it swings, so the highlight travels over the print.
- Drag with the pointer applies force at the grab point; release hands the momentum back to the rigid body.
- Click or tap turns the card over to show the back (explicit, not a fling), and the click sound fires on that.
- Keep the edge glow on the cards around the section.
- Her design is unchanged: same front and back artwork, same text, same QR (must stay scannable), same CV link.

## Open decision (needs her answer before the face is built)

- **CSS3DRenderer** — the real DOM card lives in 3D. Her design stays pixel-exact and text stays crisp, but lighting can only be faked with a moving highlight layer, and the card has no real thickness.
- **WebGL mesh** — the card is a textured plane baked from her DOM at ~2048px, with real lights and a real edge. Closest to the reference, but the text becomes a bitmap and small type can soften on low-DPI screens.

Recommended: WebGL mesh, with the QR drawn as its own crisp texture so it stays scannable, and the real card markup kept in the DOM for screen readers and links.

## Done so far

- Card textures baked from the designed card (commit `ae7d130`, the version she reviewed):
  `public/data/card-front.png` and `public/data/card-back.png`, 1160x1704 (4x of the 290x426 card).
  Text is legible at 1:1 and the back QR decodes from the texture (`zxing-cpp` reads
  `https://www.linkedin.com/in/nancy-ahmed-`).
- Bake tool: `tools/bake-card.mjs`. It needs a build of the designed card, so bake from a worktree:
  `git worktree add /workspace/wt-design ae7d130`, symlink `node_modules`, `npx ng build`,
  then `node tools/bake-card.mjs <that>/docs <out dir>` (serves the build on :8098 and screenshots
  `.id-card-holder` front and back at deviceScaleFactor 4).
- `three@0.169.0` installed.

## Next steps

1. New `card3d` component in `src/app/shared/` replacing the old card markup in the about section: plane with the baked front/back textures, rope of point masses, rigid-body card, key/fill/rim lights.
2. Drag applies force at the grab point; release hands momentum back. Target: settles in ~1.5s, no idle drift.
3. Click/tap flips 180 degrees to the back (explicit, never a fling) and fires the click sound.
4. Keep the edge glow; verify it still tracks the pointer.
5. Record drag → click flip → settle as a video, plus a close-up of the face for sharpness, and decode the QR from a rendered frame before asking to merge.

## How to verify (same as before)

- Build: `npx ng build` (writes `docs/`, which is what GitHub Pages serves from `main`).
- Screenshots: puppeteer-core with `/usr/bin/google-chrome --no-sandbox`, deviceScaleFactor 2.
- Live checks: compare the served bundle hash, poll `https://nancyahmedzzz.github.io/myportfolio/` until Pages publishes.
