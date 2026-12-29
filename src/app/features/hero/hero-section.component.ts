import { ChangeDetectionStrategy, Component } from '@angular/core';
import { LetterRevealDirective } from '../../shared/directives/letter-reveal.directive';
import { TranslateAriaDirective, TranslateDirective } from '../../shared/directives/translate.directive';

@Component({
  selector: 'app-hero-section',
  imports: [TranslateDirective, TranslateAriaDirective, LetterRevealDirective],
  templateUrl: './hero-section.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class HeroSectionComponent {
  /** Tagline treatment. Switch in one word: 'serif' | 'kicker' | 'duo'. */
  readonly mottoVariant: 'serif' | 'kicker' | 'duo' = 'serif';
}
