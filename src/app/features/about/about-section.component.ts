import { ChangeDetectionStrategy, Component } from '@angular/core';
import { LanyardDirective } from '../../shared/directives/lanyard.directive';
import { TranslateDirective, TranslateHtmlDirective } from '../../shared/directives/translate.directive';

@Component({
  selector: 'app-about-section',
  imports: [TranslateDirective, TranslateHtmlDirective, LanyardDirective],
  templateUrl: './about-section.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class AboutSectionComponent {}
