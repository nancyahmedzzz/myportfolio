import { ChangeDetectionStrategy, Component } from '@angular/core';

@Component({
  selector: 'app-space-background',
  templateUrl: './space-background.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class SpaceBackgroundComponent {}
