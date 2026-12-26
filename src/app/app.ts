import { DOCUMENT } from '@angular/common';
import { AfterViewInit, ChangeDetectionStrategy, Component, inject } from '@angular/core';
import { ClickSoundService } from './core/services/click-sound.service';
import { RevealService } from './core/services/reveal.service';
import { SpaceBackgroundComponent } from './features/background/space-background.component';
import { AstrolabeDecoComponent } from './features/astrolabe/astrolabe-deco.component';
import { TopControlsComponent } from './features/top-controls/top-controls.component';
import { SiteNavComponent } from './features/navigation/site-nav.component';
import { HeroSectionComponent } from './features/hero/hero-section.component';
import { AboutSectionComponent } from './features/about/about-section.component';
import { SkillsMarqueeComponent } from './features/marquee/skills-marquee.component';
import { ExperienceSectionComponent } from './features/experience/experience-section.component';
import { ProjectsSectionComponent } from './features/projects/projects-section.component';
import { ProjectModalComponent } from './features/projects/project-modal.component';
import { ServicesSectionComponent } from './features/services/services-section.component';
import { ContactSectionComponent } from './features/contact/contact-section.component';
import { SiteFooterComponent } from './features/footer/site-footer.component';
import { ToastComponent } from './features/ui/toast.component';
import { ScrollTopComponent } from './features/ui/scroll-top.component';

const FIRST_PAINT_REVEAL_DELAY_MS = 50;
const FIRST_PAINT_REVEAL_MARGIN_PX = 100;

@Component({
  selector: 'app-root',
  imports: [
    SpaceBackgroundComponent,
    AstrolabeDecoComponent,
    TopControlsComponent,
    SiteNavComponent,
    HeroSectionComponent,
    AboutSectionComponent,
    SkillsMarqueeComponent,
    ExperienceSectionComponent,
    ProjectsSectionComponent,
    ProjectModalComponent,
    ServicesSectionComponent,
    ContactSectionComponent,
    SiteFooterComponent,
    ToastComponent,
    ScrollTopComponent,
  ],
  templateUrl: './app.html',
  preserveWhitespaces: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class App implements AfterViewInit {
  private readonly document = inject(DOCUMENT);
  private readonly reveal = inject(RevealService);
  private readonly clickSound = inject(ClickSoundService);

  ngAfterViewInit(): void {
    this.clickSound.listenForClicks();
    setTimeout(
      () => this.reveal.revealAboveTheFold(this.document.body, FIRST_PAINT_REVEAL_MARGIN_PX),
      FIRST_PAINT_REVEAL_DELAY_MS,
    );
    this.reveal.observe(this.document.body);
  }
}
