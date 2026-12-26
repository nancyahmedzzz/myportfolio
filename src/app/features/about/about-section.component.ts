import { ChangeDetectionStrategy, Component } from '@angular/core';
import { Card3DComponent } from '../../shared/card3d/card3d.component';
import { TranslateDirective, TranslateHtmlDirective } from '../../shared/directives/translate.directive';

@Component({
  selector: 'app-about-section',
  imports: [TranslateDirective, TranslateHtmlDirective, Card3DComponent],
  templateUrl: './about-section.component.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class AboutSectionComponent {}
