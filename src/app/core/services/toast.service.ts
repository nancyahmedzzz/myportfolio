import { Injectable, signal } from '@angular/core';

const VISIBLE_MS = 2500;

/** Shows one short status message at a time, bottom of the screen. */
@Injectable({ providedIn: 'root' })
export class ToastService {
  private readonly currentMessage = signal('');
  private readonly currentVisible = signal(false);
  private timer?: ReturnType<typeof setTimeout>;

  readonly message = this.currentMessage.asReadonly();
  readonly visible = this.currentVisible.asReadonly();

  show(message: string): void {
    this.currentMessage.set(message);
    this.currentVisible.set(true);
    clearTimeout(this.timer);
    this.timer = setTimeout(() => this.currentVisible.set(false), VISIBLE_MS);
  }
}
