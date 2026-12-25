import { ChangeDetectionStrategy, Component } from '@angular/core';

@Component({
  selector: 'app-skills-marquee',
  templateUrl: './skills-marquee.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class SkillsMarqueeComponent {}
