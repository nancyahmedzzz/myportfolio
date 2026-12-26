import { AfterViewInit, ChangeDetectionStrategy, Component, ElementRef, OnDestroy, ViewChild, inject } from '@angular/core';
import { ClickSoundService } from '../../core/services/click-sound.service';
import { Card3D } from './card3d';

/** Mounts the Three.js lanyard badge and owns its lifetime. */
@Component({
  selector: 'app-card3d',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `<div #host class="card3d-host"></div>`,
  styles: [
    `
      :host {
        display: block;
        width: 100%;
        height: 100%;
      }
      .card3d-host {
        width: 100%;
        height: 100%;
      }
    `,
  ],
})
export class Card3DComponent implements AfterViewInit, OnDestroy {
  @ViewChild('host', { static: true }) private host!: ElementRef<HTMLDivElement>;

  private readonly sound = inject(ClickSoundService);
  private card?: Card3D;

  ngAfterViewInit(): void {
    this.card = new Card3D(this.host.nativeElement, {
      frontTexture: './data/card-front.jpg',
      backTexture: './data/card-back.png',
      onFlip: () => this.sound.play(),
    });
  }

  ngOnDestroy(): void {
    this.card?.dispose();
  }
}
