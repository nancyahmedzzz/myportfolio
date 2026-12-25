import { ChangeDetectionStrategy, Component } from '@angular/core';
import { TranslateAriaDirective, TranslateDirective } from '../../shared/directives/translate.directive';

@Component({
  selector: 'app-hero-section',
  imports: [TranslateDirective, TranslateAriaDirective],
  templateUrl: './hero-section.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class HeroSectionComponent {}
