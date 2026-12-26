var px=Object.defineProperty,mx=Object.defineProperties;var gx=Object.getOwnPropertyDescriptors;var wm=Object.getOwnPropertySymbols;var vx=Object.prototype.hasOwnProperty,yx=Object.prototype.propertyIsEnumerable;var Tm=(n,e,t)=>e in n?px(n,e,{enumerable:!0,configurable:!0,writable:!0,value:t}):n[e]=t,Ot=(n,e)=>{for(var t in e||={})vx.call(e,t)&&Tm(n,t,e[t]);if(wm)for(var t of wm(e))yx.call(e,t)&&Tm(n,t,e[t]);return n},Ht=(n,e)=>mx(n,gx(e));var ls=[null],ha=[!1],lr=1,_x=null,Kt=Symbol("SIGNAL");function Ce(n){let e=ls[0];return ls[0]=n,e}function pa(){return ls[0]}var eo={version:0,lastCleanEpoch:0,dirty:!1,producers:void 0,producersTail:void 0,consumers:void 0,consumersTail:void 0,recomputing:!1,consumerAllowSignalWrites:!1,consumerIsAlwaysLive:!1,kind:"unknown",producerMustRecompute:()=>!1,producerRecomputeValue:()=>{},consumerMarkedDirty:()=>{},consumerOnSignalRead:()=>{}};function to(n){if(ha[0])throw new Error("");let e=ls[0];if(e===null)return;e.consumerOnSignalRead(n);let t=e.producersTail;if(t!==void 0&&t.producer===n)return;let i,r=e.recomputing;if(r&&(i=t!==void 0?t.nextProducer:e.producers,i!==void 0&&i.producer===n)){e.producersTail=i,i.lastReadVersion=n.version,i.knownValidAtEpoch=lr;return}let o=n.consumersTail;if(o!==void 0&&o.consumer===e&&(!r||o.knownValidAtEpoch===lr))return;let s=io(e),a={producer:n,consumer:e,nextProducer:i,prevConsumer:void 0,knownValidAtEpoch:lr,lastReadVersion:n.version,nextConsumer:void 0};e.producersTail=a,t!==void 0?t.nextProducer=a:e.producers=a,s&&Dm(n,a)}function Cm(){lr++}function ma(n){if(!(io(n)&&!n.dirty)&&!(!n.dirty&&n.lastCleanEpoch===lr)){if(!n.producerMustRecompute(n)&&!ds(n)){Eu(n);return}n.producerRecomputeValue(n),Eu(n)}}function Su(n){if(n.consumers===void 0)return;let e=ha[0];ha[0]=!0;try{for(let t=n.consumers;t!==void 0;t=t.nextConsumer){let i=t.consumer;i.dirty||xx(i)}}finally{ha[0]=e}}function bu(){return ls[0]?.consumerAllowSignalWrites!==!1}function xx(n){n.dirty=!0,Su(n),n.consumerMarkedDirty?.(n)}function Eu(n){n.dirty=!1,n.lastCleanEpoch=lr}function no(n){return n&&Im(n),Ce(n)}function Im(n){if(n.producersTail?.knownValidAtEpoch===lr){let e=n.producers;for(;e!==void 0;)e.knownValidAtEpoch=null,e=e.nextProducer}n.producersTail=void 0,n.recomputing=!0}function us(n,e){Ce(e),n&&Am(n)}function Am(n){n.recomputing=!1;let e=n.producersTail,t=e!==void 0?e.nextProducer:n.producers;if(t!==void 0){if(io(n))do t=Mu(t);while(t!==void 0);e!==void 0?e.nextProducer=void 0:n.producers=void 0}}function ds(n){for(let e=n.producers;e!==void 0;e=e.nextProducer){let t=e.producer,i=e.lastReadVersion;if(i!==t.version||(ma(t),i!==t.version))return!0}return!1}function ur(n){if(io(n)){let e=n.producers;for(;e!==void 0;)e=Mu(e)}n.producers=void 0,n.producersTail=void 0,n.consumers=void 0,n.consumersTail=void 0}function Dm(n,e){let t=n.consumersTail,i=io(n);if(t!==void 0?(e.nextConsumer=t.nextConsumer,t.nextConsumer=e):(e.nextConsumer=void 0,n.consumers=e),e.prevConsumer=t,n.consumersTail=e,!i)for(let r=n.producers;r!==void 0;r=r.nextProducer)Dm(r.producer,r)}function Mu(n){let e=n.producer,t=n.nextProducer,i=n.nextConsumer,r=n.prevConsumer;if(n.nextConsumer=void 0,n.prevConsumer=void 0,i!==void 0?i.prevConsumer=r:e.consumersTail=r,r!==void 0)r.nextConsumer=i;else if(e.consumers=i,!io(e)){let o=e.producers;for(;o!==void 0;)o=Mu(o)}return t}function io(n){return n.consumerIsAlwaysLive||n.consumers!==void 0}function wu(n){_x?.(n)}function Tu(n,e){return Object.is(n,e)}function fs(n,e){let t=Object.create(Ex);t.computation=n,e!==void 0&&(t.equal=e);let i=()=>{if(ma(t),to(t),t.value===Qr)throw t.error;return t.value};return i[Kt]=t,wu(t),i}var _u=Symbol("UNSET"),xu=Symbol("COMPUTING"),Qr=Symbol("ERRORED"),Ex=Ht(Ot({},eo),{value:_u,dirty:!0,error:null,equal:Tu,kind:"computed",producerMustRecompute(n){return n.value===_u||n.value===xu},producerRecomputeValue(n){if(n.value===xu)throw new Error("");let e=n.value;n.value=xu;let t=no(n),i,r=!1;try{i=n.computation(),Ce(null),r=e!==_u&&e!==Qr&&i!==Qr&&n.equal(e,i),n.error=null}catch(o){i=Qr,n.error=o}finally{us(n,t)}if(r){n.value=e;return}n.value=i,n.version++}});function Sx(){throw new Error}var Rm=Sx;function Nm(n){Rm(n)}function Cu(n){Rm=n}var bx=null;function Iu(n,e){let t=Object.create(hs);t.value=n,e!==void 0&&(t.equal=e);let i=()=>Pm(t);return i[Kt]=t,wu(t),[i,s=>ro(t,s),s=>Lm(t,s)]}function Pm(n){return to(n),n.value}function ro(n,e){bu()||Nm(n),n.equal(n.value,e)||(n.value=e,Mx(n))}function Lm(n,e){bu()||Nm(n),ro(n,e(n.value))}var hs=Ht(Ot({},eo),{equal:Tu,value:void 0,kind:"signal"});function Mx(n){n.version++,Cm(),Su(n),bx?.(n)}var Au=Ht(Ot({},eo),{consumerIsAlwaysLive:!0,consumerAllowSignalWrites:!0,dirty:!0,kind:"effect"});function Du(n){if(n.dirty=!1,n.version>0&&!ds(n))return;n.version++;let e=no(n);try{n.cleanup(),n.fn()}finally{us(n,e)}}var Ru=[void 0];function ga(){return Ru[0]}function Qn(n){let e=Ru[0];return Ru[0]=n,e}var Om=Symbol("NotFound");function oo(n){return n===Om||n?.name==="\u0275NotFound"}function sn(n){return typeof n=="function"}function va(n){let t=n(i=>{Error.call(i),i.stack=new Error().stack});return t.prototype=Object.create(Error.prototype),t.prototype.constructor=t,t}var ya=va(n=>function(t){n(this),this.message=t?`${t.length} errors occurred during unsubscription:
${t.map((i,r)=>`${r+1}) ${i.toString()}`).join(`
  `)}`:"",this.name="UnsubscriptionError",this.errors=t});function ps(n,e){if(n){let t=n.indexOf(e);0<=t&&n.splice(t,1)}}var Jt=class n{constructor(e){this.initialTeardown=e,this.closed=!1,this._parentage=null,this._finalizers=null}unsubscribe(){let e;if(!this.closed){this.closed=!0;let{_parentage:t}=this;if(t)if(this._parentage=null,Array.isArray(t))for(let o of t)o.remove(this);else t.remove(this);let{initialTeardown:i}=this;if(sn(i))try{i()}catch(o){e=o instanceof ya?o.errors:[o]}let{_finalizers:r}=this;if(r){this._finalizers=null;for(let o of r)try{km(o)}catch(s){e=e??[],s instanceof ya?e=[...e,...s.errors]:e.push(s)}}if(e)throw new ya(e)}}add(e){var t;if(e&&e!==this)if(this.closed)km(e);else{if(e instanceof n){if(e.closed||e._hasParent(this))return;e._addParent(this)}(this._finalizers=(t=this._finalizers)!==null&&t!==void 0?t:[]).push(e)}}_hasParent(e){let{_parentage:t}=this;return t===e||Array.isArray(t)&&t.includes(e)}_addParent(e){let{_parentage:t}=this;this._parentage=Array.isArray(t)?(t.push(e),t):t?[t,e]:e}_removeParent(e){let{_parentage:t}=this;t===e?this._parentage=null:Array.isArray(t)&&ps(t,e)}remove(e){let{_finalizers:t}=this;t&&ps(t,e),e instanceof n&&e._removeParent(this)}};Jt.EMPTY=(()=>{let n=new Jt;return n.closed=!0,n})();var Nu=Jt.EMPTY;function _a(n){return n instanceof Jt||n&&"closed"in n&&sn(n.remove)&&sn(n.add)&&sn(n.unsubscribe)}function km(n){sn(n)?n():n.unsubscribe()}var Fn={onUnhandledError:null,onStoppedNotification:null,Promise:void 0,useDeprecatedSynchronousErrorHandling:!1,useDeprecatedNextContext:!1};var so={setTimeout(n,e,...t){let{delegate:i}=so;return i?.setTimeout?i.setTimeout(n,e,...t):setTimeout(n,e,...t)},clearTimeout(n){let{delegate:e}=so;return(e?.clearTimeout||clearTimeout)(n)},delegate:void 0};function Fm(n){so.setTimeout(()=>{let{onUnhandledError:e}=Fn;if(e)e(n);else throw n})}function Pu(){}var Um=Lu("C",void 0,void 0);function Bm(n){return Lu("E",void 0,n)}function Hm(n){return Lu("N",n,void 0)}function Lu(n,e,t){return{kind:n,value:e,error:t}}var dr=null;function ao(n){if(Fn.useDeprecatedSynchronousErrorHandling){let e=!dr;if(e&&(dr={errorThrown:!1,error:null}),n(),e){let{errorThrown:t,error:i}=dr;if(dr=null,t)throw i}}else n()}function Vm(n){Fn.useDeprecatedSynchronousErrorHandling&&dr&&(dr.errorThrown=!0,dr.error=n)}var fr=class extends Jt{constructor(e){super(),this.isStopped=!1,e?(this.destination=e,_a(e)&&e.add(this)):this.destination=Cx}static create(e,t,i){return new co(e,t,i)}next(e){this.isStopped?ku(Hm(e),this):this._next(e)}error(e){this.isStopped?ku(Bm(e),this):(this.isStopped=!0,this._error(e))}complete(){this.isStopped?ku(Um,this):(this.isStopped=!0,this._complete())}unsubscribe(){this.closed||(this.isStopped=!0,super.unsubscribe(),this.destination=null)}_next(e){this.destination.next(e)}_error(e){try{this.destination.error(e)}finally{this.unsubscribe()}}_complete(){try{this.destination.complete()}finally{this.unsubscribe()}}},wx=Function.prototype.bind;function Ou(n,e){return wx.call(n,e)}var Fu=class{constructor(e){this.partialObserver=e}next(e){let{partialObserver:t}=this;if(t.next)try{t.next(e)}catch(i){xa(i)}}error(e){let{partialObserver:t}=this;if(t.error)try{t.error(e)}catch(i){xa(i)}else xa(e)}complete(){let{partialObserver:e}=this;if(e.complete)try{e.complete()}catch(t){xa(t)}}},co=class extends fr{constructor(e,t,i){super();let r;if(sn(e)||!e)r={next:e??void 0,error:t??void 0,complete:i??void 0};else{let o;this&&Fn.useDeprecatedNextContext?(o=Object.create(e),o.unsubscribe=()=>this.unsubscribe(),r={next:e.next&&Ou(e.next,o),error:e.error&&Ou(e.error,o),complete:e.complete&&Ou(e.complete,o)}):r=e}this.destination=new Fu(r)}};function xa(n){Fn.useDeprecatedSynchronousErrorHandling?Vm(n):Fm(n)}function Tx(n){throw n}function ku(n,e){let{onStoppedNotification:t}=Fn;t&&so.setTimeout(()=>t(n,e))}var Cx={closed:!0,next:Pu,error:Tx,complete:Pu};var zm=typeof Symbol=="function"&&Symbol.observable||"@@observable";function Gm(n){return n}function jm(n){return n.length===0?Gm:n.length===1?n[0]:function(t){return n.reduce((i,r)=>r(i),t)}}var ei=class n{constructor(e){e&&(this._subscribe=e)}lift(e){let t=new n;return t.source=this,t.operator=e,t}subscribe(e,t,i){let r=Ax(e)?e:new co(e,t,i);return ao(()=>{let{operator:o,source:s}=this;r.add(o?o.call(r,s):s?this._subscribe(r):this._trySubscribe(r))}),r}_trySubscribe(e){try{return this._subscribe(e)}catch(t){e.error(t)}}forEach(e,t){return t=Wm(t),new t((i,r)=>{let o=new co({next:s=>{try{e(s)}catch(a){r(a),o.unsubscribe()}},error:r,complete:i});this.subscribe(o)})}_subscribe(e){var t;return(t=this.source)===null||t===void 0?void 0:t.subscribe(e)}[zm](){return this}pipe(...e){return jm(e)(this)}toPromise(e){return e=Wm(e),new e((t,i)=>{let r;this.subscribe(o=>r=o,o=>i(o),()=>t(r))})}};ei.create=n=>new ei(n);function Wm(n){var e;return(e=n??Fn.Promise)!==null&&e!==void 0?e:Promise}function Ix(n){return n&&sn(n.next)&&sn(n.error)&&sn(n.complete)}function Ax(n){return n&&n instanceof fr||Ix(n)&&_a(n)}function Dx(n){return sn(n?.lift)}function $m(n){return e=>{if(Dx(e))return e.lift(function(t){try{return n(t,this)}catch(i){this.error(i)}});throw new TypeError("Unable to lift unknown Observable type")}}function qm(n,e,t,i,r){return new Uu(n,e,t,i,r)}var Uu=class extends fr{constructor(e,t,i,r,o,s){super(e),this.onFinalize=o,this.shouldUnsubscribe=s,this._next=t?function(a){try{t(a)}catch(c){e.error(c)}}:super._next,this._error=r?function(a){try{r(a)}catch(c){e.error(c)}finally{this.unsubscribe()}}:super._error,this._complete=i?function(){try{i()}catch(a){e.error(a)}finally{this.unsubscribe()}}:super._complete}unsubscribe(){var e;if(!this.shouldUnsubscribe||this.shouldUnsubscribe()){let{closed:t}=this;super.unsubscribe(),!t&&((e=this.onFinalize)===null||e===void 0||e.call(this))}}};var Xm=va(n=>function(){n(this),this.name="ObjectUnsubscribedError",this.message="object unsubscribed"});var An=class extends ei{constructor(){super(),this.closed=!1,this.currentObservers=null,this.observers=[],this.isStopped=!1,this.hasError=!1,this.thrownError=null}lift(e){let t=new Ea(this,this);return t.operator=e,t}_throwIfClosed(){if(this.closed)throw new Xm}next(e){ao(()=>{if(this._throwIfClosed(),!this.isStopped){this.currentObservers||(this.currentObservers=Array.from(this.observers));for(let t of this.currentObservers)t.next(e)}})}error(e){ao(()=>{if(this._throwIfClosed(),!this.isStopped){this.hasError=this.isStopped=!0,this.thrownError=e;let{observers:t}=this;for(;t.length;)t.shift().error(e)}})}complete(){ao(()=>{if(this._throwIfClosed(),!this.isStopped){this.isStopped=!0;let{observers:e}=this;for(;e.length;)e.shift().complete()}})}unsubscribe(){this.isStopped=this.closed=!0,this.observers=this.currentObservers=null}get observed(){var e;return((e=this.observers)===null||e===void 0?void 0:e.length)>0}_trySubscribe(e){return this._throwIfClosed(),super._trySubscribe(e)}_subscribe(e){return this._throwIfClosed(),this._checkFinalizedStatuses(e),this._innerSubscribe(e)}_innerSubscribe(e){let{hasError:t,isStopped:i,observers:r}=this;return t||i?Nu:(this.currentObservers=null,r.push(e),new Jt(()=>{this.currentObservers=null,ps(r,e)}))}_checkFinalizedStatuses(e){let{hasError:t,thrownError:i,isStopped:r}=this;t?e.error(i):r&&e.complete()}asObservable(){let e=new ei;return e.source=this,e}};An.create=(n,e)=>new Ea(n,e);var Ea=class extends An{constructor(e,t){super(),this.destination=e,this.source=t}next(e){var t,i;(i=(t=this.destination)===null||t===void 0?void 0:t.next)===null||i===void 0||i.call(t,e)}error(e){var t,i;(i=(t=this.destination)===null||t===void 0?void 0:t.error)===null||i===void 0||i.call(t,e)}complete(){var e,t;(t=(e=this.destination)===null||e===void 0?void 0:e.complete)===null||t===void 0||t.call(e)}_subscribe(e){var t,i;return(i=(t=this.source)===null||t===void 0?void 0:t.subscribe(e))!==null&&i!==void 0?i:Nu}};var ms=class extends An{constructor(e){super(),this._value=e}get value(){return this.getValue()}_subscribe(e){let t=super._subscribe(e);return!t.closed&&e.next(this._value),t}getValue(){let{hasError:e,thrownError:t,_value:i}=this;if(e)throw t;return this._throwIfClosed(),i}next(e){super.next(this._value=e)}};function Bu(n,e){return $m((t,i)=>{let r=0;t.subscribe(qm(i,o=>{i.next(n.call(e,o,r++))}))})}var ed="https://angular.dev/best-practices/security#preventing-cross-site-scripting-xss",je=class extends Error{code;constructor(e,t){super(td(e,t)),this.code=e}};function Rx(n){return`NG0${Math.abs(n)}`}function td(n,e){return`${Rx(n)}${e?": "+e:""}`}function mt(n){for(let e in n)if(n[e]===mt)return e;throw Error("")}function Aa(n){if(typeof n=="string")return n;if(Array.isArray(n))return`[${n.map(Aa).join(", ")}]`;if(n==null)return""+n;let e=n.overriddenName||n.name;if(e)return`${e}`;let t=n.toString();if(t==null)return""+t;let i=t.indexOf(`
`);return i>=0?t.slice(0,i):t}function Da(n,e){return n?e?`${n} ${e}`:n:e||""}var Nx=mt({__forward_ref__:mt});function Ra(n){return n.__forward_ref__=Ra,n}function xn(n){return Qm(n)?n():n}function Qm(n){return typeof n=="function"&&Object.hasOwn(n,Nx)&&n.__forward_ref__===Ra}function gt(n){return{token:n.token,providedIn:n.providedIn||null,factory:n.factory,value:void 0}}function Na(n){return Px(n,Pa)}function Px(n,e){return Object.hasOwn(n,e)&&n[e]||null}function Lx(n){let e=n?.[Pa]??null;return e||null}function Vu(n){return n&&Object.hasOwn(n,ba)?n[ba]:null}var Pa=mt({\u0275prov:mt}),ba=mt({\u0275inj:mt}),Je=class{_desc;ngMetadataName="InjectionToken";\u0275prov;constructor(e,t){this._desc=e,this.\u0275prov=void 0,typeof t=="number"?this.__NG_ELEMENT_ID__=t:t!==void 0&&(this.\u0275prov=gt({token:this,providedIn:t.providedIn||"root",factory:t.factory}))}get multi(){return this}toString(){return`InjectionToken ${this._desc}`}};function nd(n){return n&&!!n.\u0275providers}var id=mt({\u0275cmp:mt}),rd=mt({\u0275dir:mt}),od=mt({\u0275pipe:mt});var zu=mt({\u0275fac:mt}),vr=mt({__NG_ELEMENT_ID__:mt}),Ym=mt({__NG_ENV_ID__:mt});function yr(n){return sd(n,"@Component"),n[id]||null}function La(n){return sd(n,"@Directive"),n[rd]||null}function eg(n){return sd(n,"@Pipe"),n[od]||null}function sd(n,e){if(n==null)throw new je(-919,!1)}function Oa(n){return typeof n=="string"?n:n==null?"":String(n)}var tg=mt({ngErrorCode:mt}),Ox=mt({ngErrorMessage:mt}),kx=mt({ngTokenPath:mt});function ad(n,e){return ng("",-200,e)}function ka(n,e){throw new je(-201,!1)}function ng(n,e,t){let i=new je(e,n);return i[tg]=e,i[Ox]=n,t&&(i[kx]=t),i}function Fx(n){return n[tg]}var Gu;function ig(){return Gu}function _n(n){let e=Gu;return Gu=n,e}function cd(n,e,t){let i=Na(n);if(i&&i.providedIn=="root")return i.value===void 0?i.value=i.factory():i.value;if(t&8)return null;if(e!==void 0)return e;ka(n,"")}var Ux={},hr=Ux,Bx="__NG_DI_FLAG__",ju=class{injector;constructor(e){this.injector=e}retrieve(e,t){let i=pr(t)||0;try{return this.injector.get(e,i&8?null:hr,i)}catch(r){if(oo(r))return r;throw r}}};function Hx(n,e=0){let t=ga();if(t===void 0)throw new je(-203,!1);if(t===null)return cd(n,void 0,e);{let i=Vx(e),r=t.retrieve(n,i);if(oo(r)){if(i.optional)return null;throw r}return r}}function ft(n,e=0){return(ig()||Hx)(xn(n),e)}function ce(n,e){return ft(n,pr(e))}function pr(n){return typeof n>"u"||typeof n=="number"?n:0|(n.optional&&8)|(n.host&&1)|(n.self&&2)|(n.skipSelf&&4)}function Vx(n){return{optional:!!(n&8),host:!!(n&1),self:!!(n&2),skipSelf:!!(n&4)}}function Wu(n){let e=[];for(let t=0;t<n.length;t++){let i=xn(n[t]);if(Array.isArray(i)){if(i.length===0)throw new je(900,!1);let r,o=0;for(let s=0;s<i.length;s++){let a=i[s],c=zx(a);typeof c=="number"?c===-1?r=a.token:o|=c:r=a}e.push(ft(r,o))}else e.push(ft(i))}return e}function zx(n){return n[Bx]}function uo(n,e){let t=Object.hasOwn(n,zu);return t?n[zu]:null}function rg(n,e,t){if(n.length!==e.length)return!1;for(let i=0;i<n.length;i++){let r=n[i],o=e[i];if(t&&(r=t(r),o=t(o)),o!==r)return!1}return!0}function og(n){return n.flat(Number.POSITIVE_INFINITY)}function Fa(n,e){n.forEach(t=>Array.isArray(t)?Fa(t,e):e(t))}function ld(n,e,t){e>=n.length?n.push(t):n.splice(e,0,t)}function _s(n,e){return e>=n.length-1?n.pop():n.splice(e,1)[0]}function sg(n,e,t,i){let r=n.length;if(r==e)n.push(t,i);else if(r===1)n.push(i,n[0]),n[0]=t;else{for(r--,n.push(n[r-1],n[r]);r>e;){let o=r-2;n[r]=n[o],r--}n[e]=t,n[e+1]=i}}function Ua(n,e,t){let i=ho(n,e);return i>=0?n[i|1]=t:(i=~i,sg(n,i,e,t)),i}function Ba(n,e){let t=ho(n,e);if(t>=0)return n[t|1]}function ho(n,e){return Gx(n,e,1)}function Gx(n,e,t){let i=0,r=n.length>>t;for(;r!==i;){let o=i+(r-i>>1),s=n[o<<t];if(e===s)return o<<t;s>e?r=o:i=o+1}return~(r<<t)}var Ha={},Un=[],po=new Je(""),ud=new Je("",-1),dd=new Je(""),fo=class{get(e,t=hr){if(t===hr){let r=ng("",-201);throw r.name="\u0275NotFound",r}return t}};function xs(n){return{\u0275providers:n}}function ag(n){return xs([{provide:po,multi:!0,useValue:n}])}function cg(...n){return{\u0275providers:fd(!0,n),\u0275fromNgModule:!0}}function fd(n,...e){let t=[],i=new Set,r,o=s=>{t.push(s)};return Fa(e,s=>{let a=s;Ma(a,o,[],i)&&(r||=[],r.push(a))}),r!==void 0&&lg(r,o),t}function lg(n,e){for(let t=0;t<n.length;t++){let{ngModule:i,providers:r}=n[t];hd(r,o=>{e(o,i)})}}function Ma(n,e,t,i){if(n=xn(n),!n)return!1;let r=null,o=Vu(n),s=!o&&yr(n);if(!o&&!s){let c=n.ngModule;if(o=Vu(c),o)r=c;else return!1}else{if(s&&!s.standalone)return!1;r=n}let a=i.has(r);if(s){if(a)return!1;if(i.add(r),s.dependencies){let c=typeof s.dependencies=="function"?s.dependencies():s.dependencies;for(let l of c)Ma(l,e,t,i)}}else if(o){if(o.imports!=null&&!a){i.add(r);let l;Fa(o.imports,u=>{Ma(u,e,t,i)&&(l||=[],l.push(u))}),l!==void 0&&lg(l,e)}if(!a){let l=uo(r)||(()=>new r);e({provide:r,useFactory:l,deps:Un},r),e({provide:dd,useValue:r,multi:!0},r),e({provide:po,useValue:()=>ft(r),multi:!0},r)}let c=o.providers;if(c!=null&&!a){let l=n;hd(c,u=>{e(u,l)})}}else return!1;return r!==n&&n.providers!==void 0}function hd(n,e){for(let t of n)nd(t)&&(t=t.\u0275providers),Array.isArray(t)?hd(t,e):e(t)}var jx=mt({provide:String,useValue:mt});function ug(n){return n!==null&&typeof n=="object"&&jx in n}function Wx(n){return!!(n&&n.useExisting)}function $x(n){return!!(n&&n.useFactory)}function wa(n){return typeof n=="function"}var Es=new Je(""),Sa={},Zm={},Hu;function Ss(){return Hu===void 0&&(Hu=new fo),Hu}var Bn=class{},mr=class extends Bn{parent;source;scopes;records=new Map;_ngOnDestroyHooks=new Set;_onDestroyHooks=[];get destroyed(){return this._destroyed}_destroyed=!1;injectorDefTypes;constructor(e,t,i,r){super(),this.parent=t,this.source=i,this.scopes=r,qu(e,s=>this.processProvider(s)),this.records.set(ud,lo(void 0,this)),r.has("environment")&&this.records.set(Bn,lo(void 0,this));let o=this.records.get(Es);o!=null&&typeof o.value=="string"&&this.scopes.add(o.value),this.injectorDefTypes=new Set(this.get(dd,Un,{self:!0}))}retrieve(e,t){let i=pr(t)||0;try{return this.get(e,hr,i)}catch(r){if(oo(r))return r;throw r}}destroy(){gs(this),this._destroyed=!0;let e=Ce(null);try{for(let i of this._ngOnDestroyHooks)i.ngOnDestroy();let t=this._onDestroyHooks;this._onDestroyHooks=[];for(let i of t)i()}finally{this.records.clear(),this._ngOnDestroyHooks.clear(),this.injectorDefTypes.clear(),Ce(e)}}onDestroy(e){return gs(this),this._onDestroyHooks.push(e),()=>this.removeOnDestroy(e)}runInContext(e){gs(this);let t=Qn(this),i=_n(void 0),r;try{return e()}finally{Qn(t),_n(i)}}get(e,t=hr,i){if(gs(this),Object.hasOwn(e,Ym))return e[Ym](this);let r=pr(i),o,s=Qn(this),a=_n(void 0);try{if(!(r&4)){let l=this.records.get(e);if(l===void 0){let u=Kx(e)&&Na(e);u&&this.injectableDefInScope(u)?l=lo($u(e),Sa):l=null,this.records.set(e,l)}if(l!=null)return this.hydrate(e,l,r)}let c=r&2?Ss():this.parent;return t=r&8&&t===hr?null:t,c.get(e,t)}catch(c){let l=Fx(c);throw l===-200||l===-201?new je(l,null):c}finally{_n(a),Qn(s)}}resolveInjectorInitializers(){let e=Ce(null),t=Qn(this),i=_n(void 0),r;try{let o=this.get(po,Un,{self:!0});for(let s of o)s()}finally{Qn(t),_n(i),Ce(e)}}toString(){return"R3Injector[...]"}processProvider(e){e=xn(e);let t=wa(e)?e:xn(e&&e.provide),i=Xx(e);if(!wa(e)&&e.multi===!0){let r=this.records.get(t);r||(r=lo(void 0,Sa,!0),r.factory=()=>Wu(r.multi),this.records.set(t,r)),t=e,r.multi.push(e)}this.records.set(t,i)}hydrate(e,t,i){let r=Ce(null);try{if(t.value===Zm)throw ad("");return t.value===Sa&&(t.value=Zm,t.value=t.factory(void 0,i)),typeof t.value=="object"&&t.value&&Zx(t.value)&&this._ngOnDestroyHooks.add(t.value),t.value}finally{Ce(r)}}injectableDefInScope(e){if(!e.providedIn)return!1;let t=xn(e.providedIn);return typeof t=="string"?t==="any"||this.scopes.has(t):this.injectorDefTypes.has(t)}removeOnDestroy(e){let t=this._onDestroyHooks.indexOf(e);t!==-1&&this._onDestroyHooks.splice(t,1)}};function $u(n){let e=Na(n),t=e!==null?e.factory:uo(n);if(t!==null)return t;if(n instanceof Je)throw new je(-204,!1);if(n instanceof Function)return qx(n);throw new je(-204,!1)}function qx(n){if(n.length>0)throw new je(-204,!1);let t=Lx(n);return t!==null?()=>t.factory(n):()=>new n}function Xx(n){if(ug(n))return lo(void 0,n.useValue);{let e=dg(n);return lo(e,Sa)}}function dg(n,e,t){let i;if(wa(n)){let r=xn(n);return uo(r)||$u(r)}else if(ug(n))i=()=>xn(n.useValue);else if($x(n))i=()=>n.useFactory(...Wu(n.deps||[]));else if(Wx(n))i=(r,o)=>ft(xn(n.useExisting),o!==void 0&&o&8?8:void 0);else{let r=xn(n&&(n.useClass||n.provide));if(Yx(n))i=()=>new r(...Wu(n.deps));else return uo(r)||$u(r)}return i}function gs(n){if(n.destroyed)throw new je(-205,!1)}function lo(n,e,t=!1){return{factory:n,value:e,multi:t?[]:void 0}}function Yx(n){return!!n.deps}function Zx(n){return n!==null&&typeof n=="object"&&typeof n.ngOnDestroy=="function"}function Kx(n){return typeof n=="function"||typeof n=="object"&&n.ngMetadataName==="InjectionToken"}function qu(n,e){for(let t of n)Array.isArray(t)?qu(t,e):t&&nd(t)?qu(t.\u0275providers,e):e(t)}function Va(n,e){let t;n instanceof mr?(gs(n),t=n):t=new ju(n);let i,r=Qn(t),o=_n(void 0);try{return e()}finally{Qn(r),_n(o)}}function fg(){return ig()!==void 0||ga()!=null}var Hn=0,Ie=1,Ne=2,Tt=3,Dn=4,Qt=5,_r=6,mo=7,Nt=8,ni=9,Vn=10,Mt=11,go=12,pd=13,xr=14,an=15,yi=16,Er=17,ii=18,bs=19,md=20,hi=21,za=22,pi=23,Sn=24,Ga=25,hg=26,Ms=27,en=28,pg=1,gd=6,Vi=7,ws=8,Sr=9,Ct=10;function zi(n){return Array.isArray(n)&&typeof n[pg]=="object"}function Rn(n){return Array.isArray(n)&&n[pg]===!0}function vd(n){return(n.flags&4)!==0}function Gi(n){return n.componentOffset>-1}function ja(n){return(n.flags&1)===1}function br(n){return!!n.template}function vo(n){return(n[Ne]&512)!==0}function Mr(n){return(n[Ne]&256)===256}var Wa=(function(n){return n[n.NONE=0]="NONE",n[n.HTML=1]="HTML",n[n.STYLE=2]="STYLE",n[n.SCRIPT=3]="SCRIPT",n[n.URL=4]="URL",n[n.RESOURCE_URL=5]="RESOURCE_URL",n[n.ATTRIBUTE_NO_BINDING=6]="ATTRIBUTE_NO_BINDING",n})(Wa||{});var Ts="svg",yd="math";function jt(n){for(;Array.isArray(n);)n=n[Hn];return n}function _d(n,e){return jt(e[n])}function Nn(n,e){return jt(e[n.index])}function $a(n,e){return n.data[e]}function ri(n,e){let t=e[n];return zi(t)?t:t[Hn]}function mg(n){return(n[Ne]&4)===4}function qa(n){return(n[Ne]&128)===128}function gg(n){return Rn(n[Tt])}function ji(n,e){return e==null?null:n[e]}function xd(n){n[Er]=0}function Ed(n){n[Ne]&1024||(n[Ne]|=1024,qa(n)&&yo(n))}function vg(n,e){for(;n>0;)e=e[xr],n--;return e}function Cs(n){return!!(n[Ne]&5120||n[Sn]?.dirty)}function Xa(n){n[Vn].changeDetectionScheduler?.notify(8),n[Ne]&64&&(n[Ne]|=1024),Cs(n)&&yo(n)}function yo(n){n[Vn].changeDetectionScheduler?.notify(0);let e=mi(n);for(;e!==null&&!(e[Ne]&4096||(e[Ne]|=4096,!qa(e)));)e=mi(e)}function Ya(n,e){if(Mr(n))throw new je(911,!1);n[hi]===null&&(n[hi]=[]),n[hi].push(e)}function yg(n,e){if(n[hi]===null)return;let t=n[hi].indexOf(e);t!==-1&&n[hi].splice(t,1)}function mi(n){let e=n[Tt];return Rn(e)?e[Tt]:e}function Sd(n){return n[mo]??=[]}function bd(n){return n.cleanup??=[]}function _g(n,e,t,i){let r=Sd(e);r.push(t),n.firstCreatePass&&bd(n).push(i,r.length-1)}var We={lFrame:Ng(null),bindingsEnabled:!0,skipHydrationRootTNode:null};var Xu=!1;function xg(){return We.lFrame.elementDepthCount}function Eg(){We.lFrame.elementDepthCount++}function Md(){We.lFrame.elementDepthCount--}function Sg(){return We.bindingsEnabled}function bg(){return We.skipHydrationRootTNode!==null}function wd(n){return We.skipHydrationRootTNode===n}function Td(){We.skipHydrationRootTNode=null}function ot(){return We.lFrame.lView}function bn(){return We.lFrame.tView}function wr(n){return We.lFrame.contextLView=n,n[Nt]}function Tr(n){return We.lFrame.contextLView=null,n}function Pn(){let n=Cd();for(;n!==null&&n.type===64;)n=n.parent;return n}function Cd(){return We.lFrame.currentTNode}function Mg(){let n=We.lFrame,e=n.currentTNode;return n.isParent?e:e.parent}function _o(n,e){let t=We.lFrame;t.currentTNode=n,t.isParent=e}function Id(){return We.lFrame.isParent}function wg(){We.lFrame.isParent=!1}function Ad(){return Xu}function vs(n){let e=Xu;return Xu=n,e}function Tg(n){return We.lFrame.bindingIndex=n}function Is(){return We.lFrame.bindingIndex++}function Dd(n){let e=We.lFrame,t=e.bindingIndex;return e.bindingIndex=e.bindingIndex+n,t}function Cg(){return We.lFrame.inI18n}function Ig(n,e){let t=We.lFrame;t.bindingIndex=t.bindingRootIndex=n,Za(e)}function Ag(){return We.lFrame.currentDirectiveIndex}function Za(n){We.lFrame.currentDirectiveIndex=n}function Dg(n){let e=We.lFrame.currentDirectiveIndex;return e===-1?null:n[e]}function Ka(){return We.lFrame.currentQueryIndex}function As(n){We.lFrame.currentQueryIndex=n}function Jx(n){let e=n[Ie];return e.type===2?e.declTNode:e.type===1?n[Qt]:null}function Rd(n,e,t){if(t&4){let r=e,o=n;for(;r=r.parent,r===null&&!(t&1);)if(r=Jx(o),r===null||(o=o[xr],r.type&10))break;if(r===null)return!1;e=r,n=o}let i=We.lFrame=Rg();return i.currentTNode=e,i.lView=n,!0}function Ja(n){let e=Rg(),t=n[Ie];We.lFrame=e,e.currentTNode=t.firstChild,e.lView=n,e.tView=t,e.contextLView=n,e.bindingIndex=t.bindingStartIndex,e.inI18n=!1}function Rg(){let n=We.lFrame,e=n===null?null:n.child;return e===null?Ng(n):e}function Ng(n){let e={currentTNode:null,isParent:!0,lView:null,tView:null,selectedIndex:-1,contextLView:null,elementDepthCount:0,currentNamespace:null,currentDirectiveIndex:-1,bindingRootIndex:-1,bindingIndex:-1,currentQueryIndex:0,parent:n,child:null,inI18n:!1};return n!==null&&(n.child=e),e}function Pg(){let n=We.lFrame;return We.lFrame=n.parent,n.currentTNode=null,n.lView=null,n}var Nd=Pg;function Qa(){let n=Pg();n.isParent=!0,n.tView=null,n.selectedIndex=-1,n.contextLView=null,n.elementDepthCount=0,n.currentDirectiveIndex=-1,n.currentNamespace=null,n.bindingRootIndex=-1,n.bindingIndex=-1,n.currentQueryIndex=0}function Lg(n){return(We.lFrame.contextLView=vg(n,We.lFrame.contextLView))[Nt]}function _i(){return We.lFrame.selectedIndex}function Wi(n){We.lFrame.selectedIndex=n}function Pd(){let n=We.lFrame;return $a(n.tView,n.selectedIndex)}function ec(){We.lFrame.currentNamespace=Ts}function Ld(){return We.lFrame.currentNamespace}var Og=!0;function tc(){return Og}function nc(n){Og=n}function Yu(n,e=null,t=null,i){let r=kg(n,e,t,i);return r.resolveInjectorInitializers(),r}function kg(n,e=null,t=null,i,r=new Set){let o=[t||Un,cg(n)],s;return new mr(o,e||Ss(),s||null,r)}var ti=class n{static THROW_IF_NOT_FOUND=hr;static NULL=new fo;static create(e,t){if(Array.isArray(e))return Yu({name:""},t,e,"");{let i=e.name??"";return Yu({name:i},e.parent,e.providers,i)}}static \u0275prov=gt({token:n,providedIn:"any",factory:()=>ft(ud)});static __NG_ELEMENT_ID__=-1},ht=new Je(""),gi=class{static __NG_ELEMENT_ID__=Qx;static __NG_ENV_ID__=e=>e},Ta=class extends gi{_lView;constructor(e){super(),this._lView=e}get destroyed(){return Mr(this._lView)}onDestroy(e){let t=this._lView;return Ya(t,e),()=>yg(t,e)}};function Qx(){return new Ta(ot())}var Fg=!1,Ug=new Je(""),xo=(()=>{class n{taskId=0;pendingTasks=new Set;destroyed=!1;pendingTask=new ms(!1);debugTaskTracker=ce(Ug,{optional:!0});get hasPendingTasks(){return this.destroyed?!1:this.pendingTask.value}get hasPendingTasksObservable(){return this.destroyed?new ei(t=>{t.next(!1),t.complete()}):this.pendingTask}add(){!this.hasPendingTasks&&!this.destroyed&&this.pendingTask.next(!0);let t=this.taskId++;return this.pendingTasks.add(t),this.debugTaskTracker?.add(t),t}has(t){return this.pendingTasks.has(t)}remove(t){this.pendingTasks.delete(t),this.debugTaskTracker?.remove(t),this.pendingTasks.size===0&&this.hasPendingTasks&&this.pendingTask.next(!1)}ngOnDestroy(){this.pendingTasks.clear(),this.hasPendingTasks&&this.pendingTask.next(!1),this.destroyed=!0,this.pendingTask.unsubscribe()}static \u0275prov=gt({token:n,providedIn:"root",factory:()=>new n})}return n})(),Zu=class extends An{__isAsync;destroyRef=void 0;pendingTasks=void 0;constructor(e=!1){super(),this.__isAsync=e,fg()&&(this.destroyRef=ce(gi,{optional:!0})??void 0,this.pendingTasks=ce(xo,{optional:!0})??void 0)}emit(e){let t=Ce(null);try{super.next(e)}finally{Ce(t)}}subscribe(e,t,i){let r=e,o=t||(()=>null),s=i;if(e&&typeof e=="object"){let c=e;r=c.next?.bind(c),o=c.error?.bind(c),s=c.complete?.bind(c)}this.__isAsync&&(o=this.wrapInTimeout(o),r&&(r=this.wrapInTimeout(r)),s&&(s=this.wrapInTimeout(s)));let a=super.subscribe({next:r,error:o,complete:s});return e instanceof Jt&&e.add(a),a}wrapInTimeout(e){return t=>{let i=this.pendingTasks?.add();setTimeout(()=>{try{e(t)}finally{i!==void 0&&this.pendingTasks?.remove(i)}})}}},fi=Zu;function Ca(...n){}function Od(n){let e,t;function i(){n=Ca;try{t!==void 0&&typeof cancelAnimationFrame=="function"&&cancelAnimationFrame(t),e!==void 0&&clearTimeout(e)}catch{}}return e=setTimeout(()=>{n(),i()}),typeof requestAnimationFrame=="function"&&(t=requestAnimationFrame(()=>{n(),i()})),()=>i()}function Bg(n){return queueMicrotask(()=>n()),()=>{n=Ca}}var Hg="isAngularZone",En=class n{hasPendingMacrotasks=!1;hasPendingMicrotasks=!1;isStable=!0;onUnstable=new fi(!1);onMicrotaskEmpty=new fi(!1);onStable=new fi(!1);onError=new fi(!1);constructor(e){let{enableLongStackTrace:t=!1,shouldCoalesceEventChangeDetection:i=!1,shouldCoalesceRunChangeDetection:r=!1,scheduleInRootZone:o=Fg}=e;if(typeof Zone>"u")throw new je(908,!1);Zone.assertZonePatched();let s=this;s._nesting=0,s._outer=s._inner=Zone.current,Zone.TaskTrackingZoneSpec&&(s._inner=s._inner.fork(new Zone.TaskTrackingZoneSpec)),t&&Zone.longStackTraceZoneSpec&&(s._inner=s._inner.fork(Zone.longStackTraceZoneSpec)),s.shouldCoalesceEventChangeDetection=!r&&i,s.shouldCoalesceRunChangeDetection=r,s.callbackScheduled=!1,s.scheduleInRootZone=o,nE(s)}static isInAngularZone(){return typeof Zone<"u"&&Zone.current.get(Hg)===!0}static assertInAngularZone(){if(!n.isInAngularZone())throw new je(909,!1)}static assertNotInAngularZone(){if(n.isInAngularZone())throw new je(909,!1)}run(e,t,i){return this._inner.run(e,t,i)}runTask(e,t,i,r){let o=this._inner,s=o.scheduleEventTask("NgZoneEvent: "+r,e,eE,Ca,Ca);try{return o.runTask(s,t,i)}finally{o.cancelTask(s)}}runGuarded(e,t,i){return this._inner.runGuarded(e,t,i)}runOutsideAngular(e){return this._outer.run(e)}},eE={};function kd(n){if(n._nesting==0&&!n.hasPendingMicrotasks&&!n.isStable)try{n._nesting++,n.onMicrotaskEmpty.emit(null)}finally{if(n._nesting--,!n.hasPendingMicrotasks)try{n.runOutsideAngular(()=>n.onStable.emit(null))}finally{n.isStable=!0}}}function tE(n){if(n.isCheckStableRunning||n.callbackScheduled)return;n.callbackScheduled=!0;function e(){Od(()=>{n.callbackScheduled=!1,Ku(n),n.isCheckStableRunning=!0,kd(n),n.isCheckStableRunning=!1})}n.scheduleInRootZone?Zone.root.run(()=>{e()}):n._outer.run(()=>{e()}),Ku(n)}function nE(n){let e=()=>{tE(n)};n._inner=n._inner.fork({name:"angular",properties:{[Hg]:!0},onInvokeTask:(t,i,r,o,s,a)=>{if(iE(a))return t.invokeTask(r,o,s,a);try{return Km(n),t.invokeTask(r,o,s,a)}finally{(n.shouldCoalesceEventChangeDetection&&o.type==="eventTask"||n.shouldCoalesceRunChangeDetection)&&e(),Jm(n)}},onInvoke:(t,i,r,o,s,a,c)=>{try{return Km(n),t.invoke(r,o,s,a,c)}finally{n.shouldCoalesceRunChangeDetection&&!n.callbackScheduled&&!rE(a)&&e(),Jm(n)}},onHasTask:(t,i,r,o)=>{t.hasTask(r,o),i===r&&(o.change=="microTask"?(n._hasPendingMicrotasks=o.microTask,Ku(n),kd(n)):o.change=="macroTask"&&(n.hasPendingMacrotasks=o.macroTask))},onHandleError:(t,i,r,o)=>(t.handleError(r,o),n.runOutsideAngular(()=>n.onError.emit(o)),!1)})}function Ku(n){n._hasPendingMicrotasks||(n.shouldCoalesceEventChangeDetection||n.shouldCoalesceRunChangeDetection)&&n.callbackScheduled===!0?n.hasPendingMicrotasks=!0:n.hasPendingMicrotasks=!1}function Km(n){n._nesting++,n.isStable&&(n.isStable=!1,n.onUnstable.emit(null))}function Jm(n){n._nesting--,kd(n)}var ys=class{hasPendingMicrotasks=!1;hasPendingMacrotasks=!1;isStable=!0;onUnstable=new fi;onMicrotaskEmpty=new fi;onStable=new fi;onError=new fi;run(e,t,i){return e.apply(t,i)}runGuarded(e,t,i){return e.apply(t,i)}runOutsideAngular(e){return e()}runTask(e,t,i,r){return e.apply(t,i)}};function iE(n){return Vg(n,"__ignore_ng_zone__")}function rE(n){return Vg(n,"__scheduler_tick__")}function Vg(n,e){return!Array.isArray(n)||n.length!==1?!1:n[0]?.data?.[e]===!0}var vi=class{_console=console;handleError(e){this._console.error("ERROR",e)}};function zg(n){return oE(n)?n:new Ju(n)}function oE(n){return n instanceof Error||typeof n=="object"&&n!==null&&typeof n.name=="string"&&typeof n.message=="string"}var Ju=class extends Error{constructor(e){super(String(e),{cause:e}),this.name="ErrorBoundaryWrappedError"}},Cr=new Je("",{factory:()=>{let n=ce(En),e=ce(Bn),t=!1,i;return r=>{n.runOutsideAngular(()=>{e.destroyed&&!i?t?console.error("ERROR",r):setTimeout(()=>{throw r}):(i??=e.get(vi),i.handleError(r))})}}}),Gg={provide:po,useValue:()=>{let n=ce(vi,{optional:!0})},multi:!0},sE=new Je("",{factory:()=>{let n=ce(ht).defaultView;if(!n)return;let e=ce(Cr),t=o=>{e(o.reason),o.preventDefault()},i=o=>{o.error?e(o.error):e(new Error(o.message,{cause:o})),o.preventDefault()},r=()=>{n.addEventListener("unhandledrejection",t),n.addEventListener("error",i)};typeof Zone<"u"?Zone.root.run(r):r(),ce(gi).onDestroy(()=>{n.removeEventListener("error",i),n.removeEventListener("unhandledrejection",t)})}});function Fd(){return xs([ag(()=>{ce(sE)})])}function It(n,e){let[t,i,r]=Iu(n,e?.equal),o=t,s=o[Kt];return o.set=i,o.update=r,o.asReadonly=jg.bind(o),o}function jg(){let n=this[Kt];if(n.readonlyFn===void 0){let e=()=>this();e[Kt]=n,n.readonlyFn=e}return n.readonlyFn}var Ds=new Je("",{factory:()=>aE}),aE="ng";var ic=new Je(""),Rs=new Je("",{providedIn:"platform",factory:()=>"unknown"});var rc=new Je("",{factory:()=>ce(ht).body?.querySelector("[ngCspNonce]")?.getAttribute("ngCspNonce")||null});var oc=(()=>{class n{view;node;constructor(t,i){this.view=t,this.node=i}static __NG_ELEMENT_ID__=cE}return n})();function cE(){return new oc(ot(),Pn())}var gr=class{},Ns=new Je("",{factory:()=>!0});var Ud=new Je(""),sc=(()=>{class n{static \u0275prov=gt({token:n,providedIn:"root",factory:()=>new Qu})}return n})(),Qu=class{dirtyEffectCount=0;queues=new Map;add(e){this.enqueue(e),this.schedule(e)}schedule(e){e.dirty&&this.dirtyEffectCount++}remove(e){let t=e.zone,i=this.queues.get(t);i.has(e)&&(i.delete(e),e.dirty&&this.dirtyEffectCount--)}enqueue(e){let t=e.zone;this.queues.has(t)||this.queues.set(t,new Set);let i=this.queues.get(t);i.has(e)||i.add(e)}flush(){for(;this.dirtyEffectCount>0;){let e=!1;for(let[t,i]of this.queues)t===null?e||=this.flushQueue(i):e||=t.run(()=>this.flushQueue(i));e||(this.dirtyEffectCount=0)}}flushQueue(e){let t=!1;for(let i of e)i.dirty&&(this.dirtyEffectCount--,t=!0,i.run());return t}},Ia=class{constructor(e){this[Kt]=e}destroy(){this[Kt].destroy()}};function xi(n,e){let t=e?.injector??ce(ti),i=e?.manualCleanup!==!0?t.get(gi):null,r,o=t.get(oc,null,{optional:!0}),s=t.get(gr);return o!==null?(r=$g(o.view,s,n),i instanceof Ta&&i._lView===o.view&&(i=null)):r=dE(n,t.get(sc),s),r.injector=t,i!==null&&(r.onDestroyFns=[i.onDestroy(()=>r.destroy())]),new Ia(r)}var Wg=Ht(Ot({},Au),{cleanupFns:void 0,zone:null,onDestroyFns:null,run(){let n=vs(!1);try{Du(this)}finally{vs(n)}},cleanup(){if(!this.cleanupFns?.length)return;let n=Ce(null);try{for(;this.cleanupFns.length;)this.cleanupFns.pop()()}finally{this.cleanupFns=[],Ce(n)}}}),lE=Ht(Ot({},Wg),{consumerMarkedDirty(){this.scheduler.schedule(this),this.notifier.notify(12)},destroy(){if(ur(this),this.onDestroyFns!==null)for(let n of this.onDestroyFns)n();this.cleanup(),this.scheduler.remove(this)}}),uE=Ht(Ot({},Wg),{consumerMarkedDirty(){this.view[Ne]|=4096,yo(this.view),this.notifier.notify(13)},destroy(){if(ur(this),this.onDestroyFns!==null)for(let n of this.onDestroyFns)n();this.cleanup(),this.view[pi]?.delete(this)}});function $g(n,e,t){let i=Object.create(uE);return i.view=n,i.zone=typeof Zone<"u"?Zone.current:null,i.notifier=e,i.userFn=t,i.fn=qg(i,t),n[pi]??=new Set,n[pi].add(i),i.consumerMarkedDirty(i),i}function dE(n,e,t){let i=Object.create(lE);return i.userFn=n,i.fn=qg(i,n),i.scheduler=e,i.notifier=t,i.zone=typeof Zone<"u"?Zone.current:null,i.scheduler.add(i),i.notifier.notify(12),i}function qg(n,e){return()=>{e(t=>(n.cleanupFns??=[]).push(t))}}var _f=Symbol("InputSignalNode#UNSET"),Cv=Ht(Ot({},hs),{transformFn:void 0,applyValueToInputSignal(n,e){ro(n,e)}});function xf(n){return{toString:n}.toString()}var st=(function(n){return n[n.TemplateCreateStart=0]="TemplateCreateStart",n[n.TemplateCreateEnd=1]="TemplateCreateEnd",n[n.TemplateUpdateStart=2]="TemplateUpdateStart",n[n.TemplateUpdateEnd=3]="TemplateUpdateEnd",n[n.LifecycleHookStart=4]="LifecycleHookStart",n[n.LifecycleHookEnd=5]="LifecycleHookEnd",n[n.OutputStart=6]="OutputStart",n[n.OutputEnd=7]="OutputEnd",n[n.BootstrapApplicationStart=8]="BootstrapApplicationStart",n[n.BootstrapApplicationEnd=9]="BootstrapApplicationEnd",n[n.BootstrapComponentStart=10]="BootstrapComponentStart",n[n.BootstrapComponentEnd=11]="BootstrapComponentEnd",n[n.ChangeDetectionStart=12]="ChangeDetectionStart",n[n.ChangeDetectionEnd=13]="ChangeDetectionEnd",n[n.ChangeDetectionSyncStart=14]="ChangeDetectionSyncStart",n[n.ChangeDetectionSyncEnd=15]="ChangeDetectionSyncEnd",n[n.AfterRenderHooksStart=16]="AfterRenderHooksStart",n[n.AfterRenderHooksEnd=17]="AfterRenderHooksEnd",n[n.ComponentStart=18]="ComponentStart",n[n.ComponentEnd=19]="ComponentEnd",n[n.DeferBlockStateStart=20]="DeferBlockStateStart",n[n.DeferBlockStateEnd=21]="DeferBlockStateEnd",n[n.DynamicComponentStart=22]="DynamicComponentStart",n[n.DynamicComponentEnd=23]="DynamicComponentEnd",n[n.HostBindingsUpdateStart=24]="HostBindingsUpdateStart",n[n.HostBindingsUpdateEnd=25]="HostBindingsUpdateEnd",n})(st||{});function AE(n,e,t,i){e!==null?e.applyValueToInputSignal(e,i):n[t]=i}var DE=null;function RE(){return DE}var Xg=[];var vt=function(n,e=null,t){for(let i=0;i<Xg.length;i++){let r=Xg[i];r(n,e,t)}};function NE(n,e,t){let{ngOnChanges:i,ngOnInit:r,ngDoCheck:o}=e.type.prototype;if(i){let s=RE()(e);(t.preOrderHooks??=[]).push(n,s),(t.preOrderCheckHooks??=[]).push(n,s)}r&&(t.preOrderHooks??=[]).push(0-n,r),o&&((t.preOrderHooks??=[]).push(n,o),(t.preOrderCheckHooks??=[]).push(n,o))}function PE(n,e){for(let t=e.directiveStart,i=e.directiveEnd;t<i;t++){let o=n.data[t].type.prototype,{ngAfterContentInit:s,ngAfterContentChecked:a,ngAfterViewInit:c,ngAfterViewChecked:l,ngOnDestroy:u}=o;s&&(n.contentHooks??=[]).push(-t,s),a&&((n.contentHooks??=[]).push(t,a),(n.contentCheckHooks??=[]).push(t,a)),c&&(n.viewHooks??=[]).push(-t,c),l&&((n.viewHooks??=[]).push(t,l),(n.viewCheckHooks??=[]).push(t,l)),u!=null&&(n.destroyHooks??=[]).push(t,u)}}function cc(n,e,t){Iv(n,e,3,t)}function lc(n,e,t,i){(n[Ne]&3)===t&&Iv(n,e,t,i)}function Bd(n,e){let t=n[Ne];(t&3)===e&&(t&=8191,t+=1,n[Ne]=t)}function Iv(n,e,t,i){let r=i!==void 0?n[Er]&65535:0,o=i??-1,s=e.length-1,a=0;for(let c=r;c<s;c++)if(typeof e[c+1]=="number"){if(a=e[c],i!=null&&a>=i)break}else e[c]<0&&(n[Er]+=65536),(a<o||o==-1)&&(LE(n,t,e,c),n[Er]=(n[Er]&4294901760)+c+2),c++}function Yg(n,e){vt(st.LifecycleHookStart,n,e);let t=Ce(null);try{e.call(n)}finally{Ce(t),vt(st.LifecycleHookEnd,n,e)}}function LE(n,e,t,i){let r=t[i]<0,o=t[i+1],s=r?-t[i]:t[i],a=n[s];r?n[Ne]>>13<n[Er]>>16&&(n[Ne]&3)===e&&(n[Ne]+=8192,Yg(a,o)):Yg(a,o)}var So=-1,Os=class{factory;name;injectImpl;resolving=!1;canSeeViewProviders;multi;componentProviders;index;providerFactory;constructor(e,t,i,r){this.factory=e,this.name=r,this.canSeeViewProviders=t,this.injectImpl=i}};function OE(n){return(n.flags&8)!==0}function kE(n){return(n.flags&16)!==0}function FE(n,e,t){let i=0;for(;i<t.length;){let r=t[i];if(typeof r=="number"){if(r!==0)break;i++;let o=t[i++],s=t[i++],a=t[i++];n.setAttribute(e,s,a,o)}else{let o=r,s=t[++i];BE(o)?n.setProperty(e,o,s):n.setAttribute(e,o,s),i++}}return i}function UE(n){return n===3||n===4||n===6}function BE(n){return n.charCodeAt(0)===64}function wc(n,e){if(!(e===null||e.length===0))if(n===null||n.length===0)n=e.slice();else{let t=-1;for(let i=0;i<e.length;i++){let r=e[i];typeof r=="number"?t=r:t===0||(t===-1||t===2?Zg(n,t,r,null,e[++i]):Zg(n,t,r,null,null))}}return n}function Zg(n,e,t,i,r){let o=0,s=n.length;if(e===-1)s=-1;else for(;o<n.length;){let a=n[o++];if(typeof a=="number"){if(a===e){s=-1;break}else if(a>e){s=o-1;break}}}for(;o<n.length;){let a=n[o];if(typeof a=="number")break;if(a===t){r!==null&&(n[o+1]=r);return}o++,r!==null&&o++}s!==-1&&(n.splice(s,0,e),o=s+1),n.splice(o++,0,t),r!==null&&n.splice(o++,0,r)}function Av(n){return n!==So}function hc(n){return n&1048575}function HE(n){return n>>20}function pc(n,e){let t=HE(n),i=e;for(;t>0;)i=i[xr],t--;return i}var qd=!0;function Kg(n){let e=qd;return qd=n,e}var VE=256,Dv=VE-1,Rv=5,zE=0,oi={};function GE(n,e,t){let i;typeof t=="string"?i=t.charCodeAt(0)||0:Object.hasOwn(t,vr)&&(i=t[vr]),i==null&&(i=t[vr]=zE++);let r=i&Dv,o=1<<r;e.data[n+(r>>Rv)]|=o}function Nv(n,e){let t=Pv(n,e);if(t!==-1)return t;let i=e[Ie];i.firstCreatePass&&(n.injectorIndex=e.length,Hd(i.data,n),Hd(e,null),Hd(i.blueprint,null));let r=Ef(n,e),o=n.injectorIndex;if(Av(r)){let s=hc(r),a=pc(r,e),c=a[Ie].data;for(let l=0;l<8;l++)e[o+l]=a[s+l]|c[s+l]}return e[o+8]=r,o}function Hd(n,e){n.push(0,0,0,0,0,0,0,0,e)}function Pv(n,e){return n.injectorIndex===-1||n.parent&&n.parent.injectorIndex===n.injectorIndex||e[n.injectorIndex+8]===null?-1:n.injectorIndex}function Ef(n,e){if(n.parent&&n.parent.injectorIndex!==-1)return n.parent.injectorIndex;let t=0,i=null,r=e;for(;r!==null;){if(i=Uv(r),i===null)return So;if(t++,r=r[xr],i.injectorIndex!==-1)return i.injectorIndex|t<<20}return So}function jE(n,e,t){GE(n,e,t)}function Lv(n,e,t){if(t&8||n!==void 0)return n;ka(e,"NodeInjector")}function Ov(n,e,t,i){if(t&8&&i===void 0&&(i=null),(t&3)===0){let r=n[ni],o=_n(void 0);try{return r?r.get(e,i,t&8):cd(e,i,t&8)}finally{_n(o)}}return Lv(i,e,t)}function kv(n,e,t,i=0,r){if(n!==null){if(e[Ne]&2048&&!(i&2)){let s=XE(n,e,t,i,oi);if(s!==oi)return s}let o=Fv(n,e,t,i,oi);if(o!==oi)return o}return Ov(e,t,i,r)}function Fv(n,e,t,i,r){let o=$E(t);if(typeof o=="function"){if(!Rd(e,n,i))return i&1?Lv(r,t,i):Ov(e,t,i,r);try{let s;if(s=o(i),s==null&&!(i&8))ka(t);else return s}finally{Nd()}}else if(typeof o=="number"){let s=null,a=Pv(n,e),c=So,l=i&1?e[an][Qt]:null;for((a===-1||i&4)&&(c=a===-1?Ef(n,e):e[a+8],c===So||!Qg(i,!1)?a=-1:(s=e[Ie],a=hc(c),e=pc(c,e)));a!==-1;){let u=e[Ie];if(Jg(o,a,u.data)){let f=WE(a,e,t,s,i,l);if(f!==oi)return f}c=e[a+8],c!==So&&Qg(i,e[Ie].data[a+8]===l)&&Jg(o,a,e)?(s=u,a=hc(c),e=pc(c,e)):a=-1}}return r}function WE(n,e,t,i,r,o){let s=e[Ie],a=s.data[n+8],c=i==null?Gi(a)&&qd:i!=s&&(a.type&3)!==0,l=r&1&&o===a,u=uc(a,s,t,c,l);return u!==null?mc(e,s,u,a,r):oi}function uc(n,e,t,i,r){let o=n.providerIndexes,s=e.data,a=o&1048575,c=n.directiveStart,l=n.directiveEnd,u=o>>20,f=i?a:a+u,h=r?a+u:l;for(let p=f;p<h;p++){let v=s[p];if(p<c&&t===v||p>=c&&v.type===t)return p}if(r){let p=s[c];if(p&&br(p)&&p.type===t)return c}return null}function mc(n,e,t,i,r){let o=n[t],s=e.data;if(o instanceof Os){let a=o;if(a.resolving)throw ad("");let c=Kg(a.canSeeViewProviders);a.resolving=!0;let l=s[t].type||s[t],u,f=a.injectImpl?_n(a.injectImpl):null,h=Rd(n,i,0),p=Ce(null);try{o=n[t]=a.factory(void 0,r,s,n,i),e.firstCreatePass&&t>=i.directiveStart&&NE(t,s[t],e)}finally{Ce(p),f!==null&&_n(f),Kg(c),a.resolving=!1,Nd()}}return o}function $E(n){if(typeof n=="string")return n.charCodeAt(0)||0;let e=Object.hasOwn(n,vr)?n[vr]:void 0;return typeof e=="number"?e>=0?e&Dv:qE:e}function Jg(n,e,t){let i=1<<n;return!!(t[e+(n>>Rv)]&i)}function Qg(n,e){return!(n&2)&&!(n&1&&e)}var Ei=class{_tNode;_lView;constructor(e,t){this._tNode=e,this._lView=t}get(e,t,i){return kv(this._tNode,this._lView,e,pr(i),t)}};function qE(){return new Ei(Pn(),ot())}function XE(n,e,t,i,r){let o=n,s=e,a=i&1?e[an][Qt]:null;for(;o!==null&&s!==null&&s[Ne]&2048&&!vo(s);){let c=Fv(o,s,t,i|2,oi);if(c!==oi)return c;if(i&=-5,i&1&&o===a)return r;let l=o.parent;if(!l){let u=s[md];if(u){let f=u.get(t,oi,i);if(f!==oi)return f}l=Uv(s),s=s[xr]}o=l}return r}function Uv(n){let e=n[Ie],t=e.type;return t===2?e.declTNode:t===1?n[Qt]:null}function Tc(n){return{token:n.token,providedIn:n.autoProvided===!1?null:"root",factory:n.factory,value:void 0}}function YE(){return Co(Pn(),ot())}function Co(n,e){return new Wn(Nn(n,e))}var Wn=(()=>{class n{nativeElement;constructor(t){this.nativeElement=t}static __NG_ELEMENT_ID__=YE}return n})();function Bv(n){return n instanceof Wn?n.nativeElement:n}function ZE(){return this._results[Symbol.iterator]()}var gc=class{_emitDistinctChangesOnly;dirty=!0;_onDirty=void 0;_results=[];_changesDetected=!1;_changes=void 0;length=0;first=void 0;last=void 0;get changes(){return this._changes??=new An}constructor(e=!1){this._emitDistinctChangesOnly=e}get(e){return this._results[e]}map(e){return this._results.map(e)}filter(e){return this._results.filter(e)}find(e){return this._results.find(e)}reduce(e,t){return this._results.reduce(e,t)}forEach(e){this._results.forEach(e)}some(e){return this._results.some(e)}toArray(){return this._results.slice()}toString(){return this._results.toString()}reset(e,t){this.dirty=!1;let i=og(e);(this._changesDetected=!rg(this._results,i,t))&&(this._results=i,this.length=i.length,this.last=i[this.length-1],this.first=i[0])}notifyOnChanges(){this._changes!==void 0&&(this._changesDetected||!this._emitDistinctChangesOnly)&&this._changes.next(this)}onDirty(e){this._onDirty=e}setDirty(){this.dirty=!0,this._onDirty?.()}destroy(){this._changes!==void 0&&(this._changes.complete(),this._changes.unsubscribe())}[Symbol.iterator]=ZE};function KE(n){let e=n.nextSibling;if(e&&n!==e.previousSibling)throw JE(e);return e}function JE(n){return new Error(`Action failed because the element is clobbered: ${n.outerHTML}`)}function Hv(n){return(n.flags&128)===128}var Sf=(function(n){return n[n.OnPush=0]="OnPush",n[n.Eager=1]="Eager",n[n.Default=1]="Default",n})(Sf||{}),Vv=new Map,QE=0;function eS(){return QE++}function tS(n){Vv.set(n[bs],n)}function Xd(n){Vv.delete(n[bs])}var ev="__ngContext__";function bo(n,e){zi(e)?(n[ev]=e[bs],tS(e)):n[ev]=e}function zv(n){return jv(n[go])}function Gv(n){return jv(n[Dn])}function jv(n){for(;n!==null&&!Rn(n);)n=n[Dn];return n}var Yd;function bf(n){Yd=n}function Wv(){if(Yd!==void 0)return Yd;if(typeof document<"u")return document;throw new je(210,!1)}var $v="r";var qv="di";var Xv=!1,Yv=new Je("",{factory:()=>Xv});var tv=new WeakMap;function nS(n,e){if(n==null||typeof n!="object")return;let t=tv.get(n);t||(t=new WeakSet,tv.set(n,t)),t.add(e)}var iS=(n,e,t,i)=>{};function rS(n,e,t,i){iS(n,e,t,i)}function Mf(n){return(n.flags&32)===32}var oS=()=>null;function Zd(n,e,t=!1){return oS(n,e,t)}function Zv(n,e){let t=n.contentQueries;if(t!==null){let i=Ce(null);try{for(let r=0;r<t.length;r+=2){let o=t[r],s=t[r+1];if(s!==-1){let a=n.data[s];As(o),a.contentQueries(2,e[s],s)}}}finally{Ce(i)}}}function Kd(n,e,t){As(0);let i=Ce(null);try{e(n,t)}finally{Ce(i)}}function Kv(n,e,t){if(vd(e)){let i=Ce(null);try{let r=e.directiveStart,o=e.directiveEnd;for(let s=r;s<o;s++){let a=n.data[s];if(a.contentQueries){let c=t[s];a.contentQueries(1,c,s)}}}finally{Ce(i)}}}var jn=(function(n){return n[n.Emulated=0]="Emulated",n[n.None=2]="None",n[n.ShadowDom=3]="ShadowDom",n[n.ExperimentalIsolatedShadowDom=4]="ExperimentalIsolatedShadowDom",n})(jn||{}),vc=class{changingThisBreaksApplicationSecurity;constructor(e){this.changingThisBreaksApplicationSecurity=e}toString(){return`SafeValue must use [property]=binding: ${this.changingThisBreaksApplicationSecurity}`}};function Mo(n){return n instanceof vc?n.changingThisBreaksApplicationSecurity:n}function Jv(n,e){let t=Qv(n);if(t!=null&&t!==e){if(t==="ResourceURL"&&e==="URL")return!0;throw new Error(`Required a safe ${e}, got a ${t} (see ${ed})`)}return t===e}function Qv(n){return n instanceof vc&&n.getTypeName()||null}var sS={"http://www.w3.org/2000/svg":Ts,"http://www.w3.org/1998/Math/MathML":yd};var aS=/^(?!javascript:)(?:[a-z0-9+.-]+:|[^&:\/?#]*(?:[\/?#]|$))/i;function ey(n){return n=String(n),n.match(aS)?n:"unsafe:"+n}function cS(n,e){return n.createText(e)}function lS(n,e,t){n.setValue(e,t)}function ty(n,e,t){return n.createElement(e,t)}function Ir(n,e,t,i,r){n.insertBefore(e,t,i,r)}function ny(n,e,t){n.appendChild(e,t)}function nv(n,e,t,i,r){i!==null?Ir(n,e,t,i,r):ny(n,e,t)}function iy(n,e,t,i){n.removeChild(null,e,t,i)}function uS(n,e,t,i,r,o,s){if(o==null)s?.(o,i||"",r),n.removeAttribute(e,r,t);else{let a=s==null?Oa(o):s(o,i||"",r);n.setAttribute(e,r,a,t)}}function dS(n,e,t){n.setAttribute(e,"style",t)}function fS(n,e,t){t===""?n.removeAttribute(e,"class"):n.setAttribute(e,"class",t)}function ry(n,e,t){let{mergedAttrs:i,classes:r,styles:o}=t;i!==null&&FE(n,e,i),r!==null&&fS(n,e,r),o!==null&&dS(n,e,o)}function Cc(n){let e=hS();return e?e.sanitize(Wa.URL,n)||"":Jv(n,"URL")?Mo(n):ey(Oa(n))}function hS(){let n=ot();return n&&n[Vn].sanitizer}function pS(n,e,t){let i=n.length;for(;;){let r=n.indexOf(e,t);if(r===-1)return r;if(r===0||n.charCodeAt(r-1)<=32){let o=e.length;if(r+o===i||n.charCodeAt(r+o)<=32)return r}t=r+1}}var oy="ng-template";function mS(n,e,t,i){let r=0;if(i){for(;r<e.length&&typeof e[r]=="string";r+=2)if(e[r]==="class"&&pS(e[r+1].toLowerCase(),t,0)!==-1)return!0}else if(wf(n))return!1;if(r=e.indexOf(1,r),r>-1){let o;for(;++r<e.length&&typeof(o=e[r])=="string";)if(o.toLowerCase()===t)return!0}return!1}function wf(n){return n.type===4&&n.value!==oy}function gS(n,e,t){let i=n.type===4&&!t?oy:n.value;return e===i}function vS(n,e,t){let i=4,r=n.attrs,o=r!==null?xS(r):0,s=!1;for(let a=0;a<e.length;a++){let c=e[a];if(typeof c=="number"){if(!s&&!zn(i)&&!zn(c))return!1;if(s&&zn(c))continue;s=!1,i=c|i&1;continue}if(!s)if(i&4){if(i=2|i&1,c!==""&&!gS(n,c,t)||c===""&&e.length===1){if(zn(i))return!1;s=!0}}else if(i&8){if(r===null||!mS(n,r,c,t)){if(zn(i))return!1;s=!0}}else{let l=e[++a],u=yS(c,r,wf(n),t);if(u===-1){if(zn(i))return!1;s=!0;continue}if(l!==""){let f;if(u>o?f="":f=r[u+1].toLowerCase(),i&2&&l!==f){if(zn(i))return!1;s=!0}}}}return zn(i)||s}function zn(n){return(n&1)===0}function yS(n,e,t,i){if(e===null)return-1;let r=0;if(i||!t){let o=!1;for(;r<e.length;){let s=e[r];if(s===n)return r;if(s===3||s===6)o=!0;else if(s===1||s===2){let a=e[++r];for(;typeof a=="string";)a=e[++r];continue}else{if(s===4)break;if(s===0){r+=4;continue}}r+=o?1:2}return-1}else return ES(e,n)}function _S(n,e,t=!1){for(let i=0;i<e.length;i++)if(vS(n,e[i],t))return!0;return!1}function xS(n){for(let e=0;e<n.length;e++){let t=n[e];if(UE(t))return e}return n.length}function ES(n,e){let t=n.indexOf(4);if(t>-1)for(t++;t<n.length;){let i=n[t];if(typeof i=="number")return-1;if(i===e)return t;t++}return-1}function iv(n,e){return n?":not("+e.trim()+")":e}function SS(n){let e=n[0],t=1,i=2,r="",o=!1;for(;t<n.length;){let s=n[t];if(typeof s=="string")if(i&2){let a=n[++t];r+="["+s+(a.length>0?'="'+a+'"':"")+"]"}else i&8?r+="."+s:i&4&&(r+=" "+s);else r!==""&&!zn(s)&&(e+=iv(o,r),r=""),i=s,o=o||!zn(i);t++}return r!==""&&(e+=iv(o,r)),e}function sy(n){return n.map(SS).join(",")}function bS(n){let e=[],t=[],i=1,r=2;for(;i<n.length;){let o=n[i];if(typeof o=="string")r===2?o!==""&&e.push(o,n[++i]):r===8&&t.push(o);else{if(!zn(r))break;r=o}i++}return t.length&&e.push(1,...t),e}var si={},Si=(function(n){return n[n.Important=1]="Important",n[n.DashCase=2]="DashCase",n})(Si||{}),MS;function Tf(n,e){return MS(n,e)}var Cf=new Set;var vL=typeof document<"u"&&typeof document?.documentElement?.getAnimations=="function";var If=(function(n){return n[n.CHANGE_DETECTION=0]="CHANGE_DETECTION",n[n.AFTER_NEXT_RENDER=1]="AFTER_NEXT_RENDER",n})(If||{}),Io=new Je(""),rv=new Set;function Af(n){rv.has(n)||(rv.add(n),performance?.mark?.("mark_feature_usage",{detail:{feature:n}}))}var ay=(()=>{class n{impl=null;execute(){this.impl?.execute()}static \u0275prov=gt({token:n,providedIn:"root",factory:()=>new n})}return n})();var $i=null,cy=null;function ov(n,e,t,i){$i?.maybeQueueEnterAnimation(n,e,t,i)}function sv(n,e,t,i){$i===null?i(!1):$i.runLeaveAnimationsWithCallback(n,e,t,i)}function wS(n,e,t){$i?.cancelLeavingNodes(n,e,t)}function TS(n,e,t){$i?.trackLeavingNodes(n,e,t)}function av(n){return $i!==null&&$i.reusedNodes.has(n)}function Vd(n){$i?.reusedNodes.delete(n)}function CS(n){cy?.initViewDetachAnimations(n)}function IS(n){cy?.clearViewDetachAnimations(n)}function Eo(n,e,t,i,r,o,s,a){if(r!=null){let c,l=!1;Rn(r)?c=r:zi(r)&&(l=!0,r=r[Hn]);let u=jt(r);n===0&&i!==null?(ov(a,i,o,t),s==null?ny(e,i,u):Ir(e,i,u,s||null,!0)):n===1&&i!==null?(Ir(e,i,u,s||null,!0),wS(o,u,a),av(u)||ov(a,i,o,t)):n===2?(a?.[hg]?.leave?.has(o.index)&&TS(o,u,a),Vd(u),sv(a,o,t,f=>{if(av(u)){Vd(u);return}iy(e,u,l,f)})):n===3&&(Vd(u),sv(a,o,t,()=>{e.destroyNode(u)})),c!=null&&VS(e,n,t,c,o,i,s)}}function AS(n,e){ly(n,e),e[Hn]=null,e[Qt]=null}function DS(n,e,t,i,r,o){i[Hn]=r,i[Qt]=e,Ac(n,i,t,1,r,o)}function ly(n,e){e[Vn].changeDetectionScheduler?.notify(9),Ac(n,e,e[Mt],2,null,null)}function RS(n){let e=n[go];if(!e)return zd(n[Ie],n);for(;e;){let t=null;if(zi(e))t=e[go];else{let i=e[Ct];i&&(t=i)}if(!t){for(;e&&!e[Dn]&&e!==n;)zi(e)&&zd(e[Ie],e),e=e[Tt];e===null&&(e=n),zi(e)&&zd(e[Ie],e),t=e&&e[Dn]}e=t}}function Df(n,e){let t=n[Sr],i=t.indexOf(e);t.splice(i,1)}function Ic(n,e){if(Mr(e))return;let t=e[Mt];t.destroyNode&&Ac(n,e,t,3,null,null),RS(e)}function zd(n,e){if(Mr(e))return;let t=Ce(null);try{e[Ne]&=-129,e[Ne]|=256,e[Sn]&&ur(e[Sn]),PS(n,e),NS(n,e),e[Ie].type===1&&e[Mt].destroy();let i=e[yi];if(i!==null&&Rn(e[Tt])){i!==e[Tt]&&Df(i,e);let r=e[ii];r!==null&&r.detachView(n)}Xd(e)}finally{Ce(t)}}function NS(n,e){let t=n.cleanup,i=e[mo];if(t!==null)for(let s=0;s<t.length-1;s+=2)if(typeof t[s]=="string"){let a=t[s+3];a>=0?i[a]():i[-a].unsubscribe(),s+=2}else{let a=i[t[s+1]];t[s].call(a)}i!==null&&(e[mo]=null);let r=e[hi];if(r!==null){e[hi]=null;for(let s=0;s<r.length;s++){let a=r[s];a()}}let o=e[pi];if(o!==null){e[pi]=null;for(let s of o)s.destroy()}}function PS(n,e){let t;if(n!=null&&(t=n.destroyHooks)!=null)for(let i=0;i<t.length;i+=2){let r=e[t[i]];if(!(r instanceof Os)){let o=t[i+1];if(Array.isArray(o))for(let s=0;s<o.length;s+=2){let a=r[o[s]],c=o[s+1];vt(st.LifecycleHookStart,a,c);try{c.call(a)}finally{vt(st.LifecycleHookEnd,a,c)}}else{vt(st.LifecycleHookStart,r,o);try{o.call(r)}finally{vt(st.LifecycleHookEnd,r,o)}}}}}function LS(n,e,t){if(e===null)throw new je(510,!1);return OS(n,e.parent,t)}function OS(n,e,t){let i=e;for(;i!==null&&i.type&168;)e=i,i=e.parent;if(i===null)return t[Hn];if(Gi(i)){let{encapsulation:r}=n.data[i.directiveStart+i.componentOffset];if(r===jn.None||r===jn.Emulated)return null}return Nn(i,t)}function kS(n,e,t){return US(n,e,t)}function FS(n,e,t){return n.type&40?Nn(n,t):null}var US=FS,cv;function Rf(n,e,t,i){let r=LS(n,i,e),o=e[Mt],s=i.parent||e[Qt],a=kS(s,i,e);if(r!=null)if(Array.isArray(t))for(let c=0;c<t.length;c++)nv(o,r,t[c],a,!1);else nv(o,r,t,a,!1);cv!==void 0&&cv(o,i,e,t,r)}function Ps(n,e){if(e!==null){let t=e.type;if(t&3)return Nn(e,n);if(t&4)return Jd(-1,n[e.index]);if(t&8){let i=e.child;if(i!==null)return Ps(n,i);{let r=n[e.index];return Rn(r)?Jd(-1,r):jt(r)}}else{if(t&128)return Ps(n,e.next);if(t&32)return Tf(e,n)()||jt(n[e.index]);{let i=uy(n,e);if(i!==null){if(Array.isArray(i))return i[0];let r=mi(n[an]);return Ps(r,i)}else return Ps(n,e.next)}}}return null}function uy(n,e){if(e!==null){let i=n[an][Qt],r=e.projection;return i.projection[r]}return null}function Jd(n,e){let t=Ct+n+1;if(t<e.length){let i=e[t],r=i[Ie].firstChild;if(r!==null)return Ps(i,r)}return e[Vi]}function Nf(n,e,t,i,r,o,s){for(;t!=null;){let a=i[ni];if(t.type===128){t=t.next;continue}let c=i[t.index],l=t.type;if(s&&e===0&&(c&&bo(jt(c),i),t.flags|=2),!Mf(t))if(l&8)Nf(n,e,t.child,i,r,o,!1),Eo(e,n,a,r,c,t,o,i);else if(l&32){let u=Tf(t,i),f;for(;f=u();)Eo(e,n,a,r,f,t,o,i);Eo(e,n,a,r,c,t,o,i)}else l&16?HS(n,e,i,t,r,o):Eo(e,n,a,r,c,t,o,i);t=s?t.projectionNext:t.next}}function Ac(n,e,t,i,r,o){n.type===3?BS(t,i,e,r,o):Nf(t,i,n.firstChild,e,r,o,!1)}function BS(n,e,t,i,r){let s=t[Ie].firstChild,a=s.next,c=jt(t[s.index]),l=jt(t[a.index]),u=a.index+1,f=t[u];if(e===1||e===0)i!==null&&(f&&f.hasChildNodes()?Ir(n,i,f,r,!0):(Ir(n,i,c,r,!0),Ir(n,i,l,r,!0)));else if(e===2){if(f||(f=document.createDocumentFragment(),t[u]=f),c&&c.parentNode===f)return;let h=c;for(;h!==null;){let p=h.nextSibling;if(f.appendChild(h),h===l)break;h=p}}}function HS(n,e,t,i,r,o){let s=t[an],c=s[Qt].projection[i.projection];if(Array.isArray(c))for(let l=0;l<c.length;l++){let u=c[l];Eo(e,n,t[ni],r,u,i,o,t)}else{let l=c,u=s[Tt];Hv(i)&&(l.flags|=128),Nf(n,e,l,u,r,o,!0)}}function VS(n,e,t,i,r,o,s){let a=i[Vi],c=jt(i);if(a!==c&&Eo(e,n,t,o,a,r,s),(i[Ne]&4)===0)for(let l=Ct;l<i.length;l++){let u=i[l];Ac(u[Ie],u,n,e,o,a)}}function zS(n,e,t,i,r){if(e)r?n.addClass(t,i):n.removeClass(t,i);else{let o=i.indexOf("-")===-1?void 0:Si.DashCase;r==null?n.removeStyle(t,i,o):(typeof r=="string"&&r.endsWith("!important")&&(r=r.slice(0,-10),o|=Si.Important),n.setStyle(t,i,r,o))}}function Pf(n,e,t,i,r,o,s,a,c,l,u){let f=en+i,h=f+r,p=GS(f,h),v=typeof l=="function"?l():l;return p[Ie]={type:n,blueprint:p,template:t,queries:null,viewQuery:a,declTNode:e,data:p.slice().fill(null,f),bindingStartIndex:f,expandoStartIndex:h,hostBindingOpCodes:null,firstCreatePass:!0,firstUpdatePass:!0,staticViewQueries:!1,staticContentQueries:!1,preOrderHooks:null,preOrderCheckHooks:null,contentHooks:null,contentCheckHooks:null,viewHooks:null,viewCheckHooks:null,destroyHooks:null,cleanup:null,contentQueries:null,components:null,directiveRegistry:typeof o=="function"?o():o,pipeRegistry:typeof s=="function"?s():s,firstChild:null,schemas:c,consts:v,incompleteFirstPass:!1,ssrId:u}}function GS(n,e){let t=[];for(let i=0;i<e;i++)t.push(i<n?null:si);return t}function jS(n){let e=n.tView;return e===null||e.incompleteFirstPass?n.tView=Pf(1,null,n.template,n.decls,n.vars,n.directiveDefs,n.pipeDefs,n.viewQuery,n.schemas,n.consts,n.id):e}function Lf(n,e,t,i,r,o,s,a,c,l,u){let f=e.blueprint.slice();return f[Hn]=r,f[Ne]=i|4|128|8|64|1024,(l!==null||n&&n[Ne]&2048)&&(f[Ne]|=2048),xd(f),f[Tt]=f[xr]=n,f[Nt]=t,f[Vn]=s||n&&n[Vn],f[Mt]=a||n&&n[Mt],f[ni]=c||n&&n[ni]||null,f[Qt]=o,f[bs]=eS(),f[_r]=u,f[md]=l,f[an]=e.type==2?n[an]:f,f}function WS(n,e,t){let i=Nn(e,n),r=jS(t),o=n[Vn].rendererFactory,s=Of(n,Lf(n,r,null,dy(t),i,e,null,o.createRenderer(i,t),null,null,null));return n[e.index]=s}function dy(n){let e=16;return n.onPush&&(e=64),e}function fy(n,e,t,i){if(t===0)return-1;let r=e.length;for(let o=0;o<t;o++)e.push(i),n.blueprint.push(i),n.data.push(null);return r}function Of(n,e){return n[go]?n[pd][Dn]=e:n[go]=e,n[pd]=e,e}function Z(n=1){hy(bn(),ot(),_i()+n,!1)}function hy(n,e,t,i){if(!i)if((e[Ne]&3)===3){let o=n.preOrderCheckHooks;o!==null&&cc(e,o,t)}else{let o=n.preOrderHooks;o!==null&&lc(e,o,0,t)}Wi(t)}var Dc=(function(n){return n[n.None=0]="None",n[n.SignalBased=1]="SignalBased",n[n.HasDecoratorInputTransform=2]="HasDecoratorInputTransform",n})(Dc||{});function Qd(n,e,t,i){let r=Ce(null);try{let[o,s,a]=n.inputs[t],c=null;(s&Dc.SignalBased)!==0&&(c=e[o][Kt]),c!==null&&c.transformFn!==void 0?i=c.transformFn(i):a!==null&&(i=a.call(e,i)),n.setInput!==null?n.setInput(e,c,i,t,o):AE(e,c,o,i)}finally{Ce(r)}}function py(n,e,t,i,r){let o=_i(),s=i&2;try{Wi(-1),s&&e.length>en&&hy(n,e,en,!1);let a=s?st.TemplateUpdateStart:st.TemplateCreateStart;vt(a,r,t),t(i,r)}finally{Wi(o);let a=s?st.TemplateUpdateEnd:st.TemplateCreateEnd;vt(a,r,t)}}function $S(n,e,t){gy(n,e,t),(t.flags&64)===64&&vy(n,e,t)}function kf(n,e,t=Nn){let i=e.localNames;if(i!==null){let r=e.index+1;for(let o=0;o<i.length;o+=2){let s=i[o+1],a=s===-1?t(e,n):n[s];n[r++]=a}}}function qS(n,e,t,i){let o=i.get(Yv,Xv)||t===jn.ShadowDom||t===jn.ExperimentalIsolatedShadowDom,s=n.selectRootElement(e,o);return XS(s),s}function XS(n){YS(n)}var YS=()=>null;function ZS(n){return n==="class"?"className":n==="for"?"htmlFor":n==="formaction"?"formAction":n==="innerHtml"?"innerHTML":n==="readonly"?"readOnly":n==="tabindex"?"tabIndex":n}function KS(n,e,t,i,r,o){let s=e[Ie];if(Ff(n,s,e,t,i)){Gi(n)&&QS(e,n.index);return}n.type&3&&(t=ZS(t)),JS(n,e,t,i,r,o)}function JS(n,e,t,i,r,o){if(n.type&3){let s=Nn(n,e);i=o!=null?o(i,n.value||"",t):i,i=my(t,s,i),r.setProperty(s,t,i)}else n.type&12}function my(n,e,t,i=!1){return n==="src"&&(e.tagName==="IMG"||e.tagName==="VIDEO")?t==null?i?t:"":Mo(t):t}function QS(n,e){let t=ri(e,n);t[Ne]&16||(t[Ne]|=64)}function gy(n,e,t){let i=t.directiveStart,r=t.directiveEnd;Gi(t)&&WS(e,t,n.data[i+t.componentOffset]),n.firstCreatePass||Nv(t,e);let o=t.initialInputs;for(let s=i;s<r;s++){let a=n.data[s],c=mc(e,n,s,t);if(bo(c,e),o!==null&&ib(e,s-i,c,a,t,o),br(a)){let l=ri(t.index,e);l[Nt]=mc(e,n,s,t)}}}function vy(n,e,t){let i=t.directiveStart,r=t.directiveEnd,o=t.index,s=Ag();try{Wi(o);for(let a=i;a<r;a++){let c=n.data[a],l=e[a];Za(a),(c.hostBindings!==null||c.hostVars!==0||c.hostAttrs!==null)&&eb(c,l)}}finally{Wi(-1),Za(s)}}function eb(n,e){n.hostBindings!==null&&n.hostBindings(1,e)}function tb(n,e){let t=n.directiveRegistry,i=null;if(t)for(let r=0;r<t.length;r++){let o=t[r];_S(e,o.selectors,!1)&&(i??=[],br(o)?i.unshift(o):i.push(o))}return i}function nb(n,e,t,i,r,o){let s=Nn(n,e);i=my(t,s,i,!0),uS(e[Mt],s,o,n.value,t,i,r)}function ib(n,e,t,i,r,o){let s=o[e];if(s!==null)for(let a=0;a<s.length;a+=2){let c=s[a],l=s[a+1];Qd(i,t,c,l)}}function yy(n,e,t,i,r){let o=en+t,s=e[Ie],a=r(s,e,n,i,t);e[o]=a,_o(n,!0);let c=n.type===2;return c?(ry(e[Mt],a,n),(xg()===0||ja(n))&&bo(a,e),Eg()):bo(a,e),tc()&&(!c||!Mf(n))&&Rf(s,e,a,n),n}function _y(n){let e=n;return Id()?wg():(e=e.parent,_o(e,!1)),e}function rb(n,e){let t=n[ni];if(!t)return;let i;try{i=t.get(Cr,null)}catch{i=null}i?.(e)}function Ff(n,e,t,i,r){let o=n.inputs?.[i],s=n.hostDirectiveInputs?.[i],a=!1;if(s)for(let c=0;c<s.length;c+=2){let l=s[c],u=s[c+1],f=e.data[l];Qd(f,t[l],u,r),a=!0}if(o)for(let c of o){let l=t[c],u=e.data[c];Qd(u,l,i,r),a=!0}return a}function ob(n,e){let t=ri(e,n),i=t[Ie];sb(i,t);let r=t[Hn];r!==null&&t[_r]===null&&(t[_r]=Zd(r,t[ni])),vt(st.ComponentStart);try{Uf(i,t,t[Nt])}finally{vt(st.ComponentEnd,t[Nt])}}function sb(n,e){for(let t=e.length;t<n.blueprint.length;t++)e.push(n.blueprint[t])}function Uf(n,e,t){Ja(e);try{let i=n.viewQuery;i!==null&&Kd(1,i,t);let r=n.template;r!==null&&py(n,e,r,1,t),n.firstCreatePass&&(n.firstCreatePass=!1),e[ii]?.finishViewCreation(n),n.staticContentQueries&&Zv(n,e),n.staticViewQueries&&Kd(2,n.viewQuery,t);let o=n.components;o!==null&&ab(e,o)}catch(i){throw n.firstCreatePass&&(n.incompleteFirstPass=!0,n.firstCreatePass=!1),i}finally{e[Ne]&=-5,Qa()}}function ab(n,e){for(let t=0;t<e.length;t++)ob(n,e[t])}function Bf(n,e,t,i){let r=Ce(null);try{let o=e.tView,s=Lf(n,o,t,16,null,e,null,null,i?.injector??null,i?.embeddedViewInjector??null,i?.dehydratedView??null),a=n[e.index];s[yi]=a;let c=n[ii];return c!==null&&(s[ii]=c.createEmbeddedView(o)),Uf(o,s,t),s}finally{Ce(r)}}function yc(n,e){return!e||e.firstChild===null||Hv(n)}function ks(n,e,t,i,r=!1){if(n.type===3){let o=n.firstChild,s=o.next,a=jt(e[o.index]),c=jt(e[s.index]),l=a;for(;l!==null&&(i.push(l),l!==c);)l=l.nextSibling;return i}for(;t!==null;){if(t.type===128){t=r?t.projectionNext:t.next;continue}let o=e[t.index];if(o!==null)if(Rn(o)){let a=o[Vi];a!==o[Hn]&&i.push(jt(o)),o[Ne]&4||xy(o,i),i.push(a)}else i.push(jt(o));let s=t.type;if(s&8)ks(n,e,t.child,i);else if(s&32){let a=Tf(t,e),c;for(;c=a();)i.push(c)}else if(s&16){let a=uy(e,t);if(Array.isArray(a))i.push(...a);else{let c=mi(e[an]);ks(c[Ie],c,a,i,!0)}}t=r?t.projectionNext:t.next}return i}function xy(n,e){for(let t=Ct;t<n.length;t++){let i=n[t],r=i[Ie].firstChild;r!==null&&ks(i[Ie],i,r,e)}}function Ey(n){if(n[Ga]!==null){for(let e of n[Ga])e.impl.addSequence(e);n[Ga].length=0}}var Sy=[];function cb(n){return n[Sn]??lb(n)}function lb(n){let e=Sy.pop()??Object.create(db);return e.lView=n,e}function ub(n){n.lView[Sn]!==n&&(n.lView=null,Sy.push(n))}var db=Ht(Ot({},eo),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:n=>{yo(n.lView)},consumerOnSignalRead(){this.lView[Sn]=this}});function fb(n){let e=n[Sn]??Object.create(hb);return e.lView=n,e}var hb=Ht(Ot({},eo),{consumerIsAlwaysLive:!0,kind:"template",consumerMarkedDirty:n=>{let e=mi(n.lView);for(;e&&!by(e[Ie]);)e=mi(e);e&&Ed(e)},consumerOnSignalRead(){this.lView[Sn]=this}});function by(n){return n.type!==2}function My(n){if(n[pi]===null)return;let e=!0;for(;e;){let t=!1;for(let i of n[pi])if(i.dirty&&(t=!0,i.zone===null||Zone.current===i.zone?i.run():i.zone.run(()=>i.run()),n[pi]===null))return;e=t&&!!(n[Ne]&4096)}}var pb=100;function wy(n,e=0){let i=n[Vn].rendererFactory,r=!1;r||i.begin?.();try{mb(n,e)}finally{r||i.end?.()}}function mb(n,e){let t=Ad();try{vs(!0),ef(n,e);let i=0;for(;Cs(n);){if(i===pb)throw new je(103,!1);i++,ef(n,1)}}finally{vs(t)}}function gb(n,e,t,i){if(Mr(e))return;let r=e[Ne],o=!1,s=!1;Ja(e);let a=!0,c=null,l=null;o||(by(n)?(l=cb(e),c=no(l)):pa()===null?(a=!1,l=fb(e),c=no(l)):e[Sn]&&(ur(e[Sn]),e[Sn]=null));try{xd(e),Tg(n.bindingStartIndex),t!==null&&py(n,e,t,2,i);let u=(r&3)===3;if(!o)if(u){let p=n.preOrderCheckHooks;p!==null&&cc(e,p,null)}else{let p=n.preOrderHooks;p!==null&&lc(e,p,0,null),Bd(e,0)}if(s||vb(e),My(e),Cy(e,0),n.contentQueries!==null&&Zv(n,e),!o)if(u){let p=n.contentCheckHooks;p!==null&&cc(e,p)}else{let p=n.contentHooks;p!==null&&lc(e,p,1),Bd(e,1)}_b(n,e);let f=n.components;f!==null&&Ay(e,f,0);let h=n.viewQuery;if(h!==null&&Kd(2,h,i),!o)if(u){let p=n.viewCheckHooks;p!==null&&cc(e,p)}else{let p=n.viewHooks;p!==null&&lc(e,p,2),Bd(e,2)}if(n.firstUpdatePass===!0&&(n.firstUpdatePass=!1),e[za]){for(let p of e[za])p();e[za]=null}o||(Ey(e),e[Ne]&=-73)}catch(u){Ty(e,u,!o)}finally{l!==null&&(us(l,c),a&&ub(l)),Qa()}}function Ty(n,e,t=!1){let i=!1,r=e,o=n,s=Ce(null);try{for(;o!==null;){if(Rn(o)){o=o[Tt];continue}let a=o[Ms];if(a)try{let c=n[an][Nt],l=c?.constructor,u={declarationInstance:c,declarationType:l,caughtBy:a},f=Ce(null);try{a(zg(r),u)}finally{Ce(f)}i=!0;break}catch(c){r=c}o=o[Tt]}}finally{Ce(s)}if(!i)throw t&&yo(n),r}function Cy(n,e){for(let t=zv(n);t!==null;t=Gv(t))for(let i=Ct;i<t.length;i++){let r=t[i];Iy(r,e)}}function vb(n){for(let e=zv(n);e!==null;e=Gv(e)){if(!(e[Ne]&2))continue;let t=e[Sr];for(let i=0;i<t.length;i++){let r=t[i];Ed(r)}}}function yb(n,e,t){vt(st.ComponentStart);let i=ri(e,n);try{Iy(i,t)}finally{vt(st.ComponentEnd,i[Nt])}}function Iy(n,e){qa(n)&&ef(n,e)}function ef(n,e){let i=n[Ie],r=n[Ne],o=n[Sn],s=!!(e===0&&r&16);if(s||=!!(r&64&&e===0),s||=!!(r&1024),s||=!!(o?.dirty&&ds(o)),s||=!1,o&&(o.dirty=!1),n[Ne]&=-5121,s)gb(i,n,i.template,n[Nt]);else if(r&4096){let a=Ce(null);try{try{My(n)}catch(l){Ty(n,l,!0)}Cy(n,1);let c=i.components;c!==null&&Ay(n,c,1),Ey(n)}finally{Ce(a)}}}function Ay(n,e,t){for(let i=0;i<e.length;i++)yb(n,e[i],t)}function _b(n,e){let t=n.hostBindingOpCodes;if(t!==null)try{for(let i=0;i<t.length;i++){let r=t[i];if(r<0)Wi(~r);else{let o=r,s=t[++i],a=t[++i];Ig(s,o);let c=e[o];vt(st.HostBindingsUpdateStart,c);try{a(2,c)}finally{vt(st.HostBindingsUpdateEnd,c)}}}}finally{Wi(-1)}}function Hf(n,e){let t=Ad()?64:1088;for(n[Vn].changeDetectionScheduler?.notify(e);n;){n[Ne]|=t;let i=mi(n);if(vo(n)&&!i)return n;n=i}return null}function Dy(n,e,t,i){return[n,!0,0,e,null,i,null,t,null,null]}function xb(n,e){let t=Ct+e;if(t<n.length)return n[t]}function Vf(n,e,t,i=!0){let r=e[Ie];if(Sb(r,e,n,t),i){let s=Jd(t,n),a=e[Mt],c=a.parentNode(n[Vi]);c!==null&&DS(r,n[Qt],a,e,c,s)}let o=e[_r];o!==null&&o.firstChild!==null&&(o.firstChild=null)}function Eb(n,e){let t=Fs(n,e);return t!==void 0&&Ic(t[Ie],t),t}function Fs(n,e){if(n.length<=Ct)return;let t=Ct+e,i=n[t];if(i){let r=i[yi];r!==null&&r!==n&&Df(r,i),e>0&&(n[t-1][Dn]=i[Dn]);let o=_s(n,Ct+e);AS(i[Ie],i);let s=o[ii];s!==null&&s.detachView(o[Ie]),i[Tt]=null,i[Dn]=null,i[Ne]&=-129}return i}function Sb(n,e,t,i){let r=Ct+i,o=t.length;i>0&&(t[r-1][Dn]=e),i<o-Ct?(e[Dn]=t[r],ld(t,Ct+i,e)):(t.push(e),e[Dn]=null),e[Tt]=t;let s=e[yi];s!==null&&t!==s&&Ry(s,e);let a=e[ii];a!==null&&a.insertView(n),Xa(e),e[Ne]|=128}function Ry(n,e){let t=n[Sr],i=e[Tt];if(zi(i))n[Ne]|=2;else{let r=i[Tt][an];e[an]!==r&&(n[Ne]|=2)}t===null?n[Sr]=[e]:t.push(e)}var wo=class{_lView;_cdRefInjectingView;_appRef=null;_attachedToViewContainer=!1;exhaustive;get rootNodes(){let e=this._lView,t=e[Ie];return ks(t,e,t.firstChild,[])}constructor(e,t){this._lView=e,this._cdRefInjectingView=t}get context(){return this._lView[Nt]}set context(e){this._lView[Nt]=e}get destroyed(){return Mr(this._lView)}destroy(){if(this._appRef)this._appRef.detachView(this);else if(this._attachedToViewContainer){let e=this._lView[Tt];if(Rn(e)){let t=e[ws],i=t?t.indexOf(this):-1;i>-1&&(Fs(e,i),_s(t,i))}this._attachedToViewContainer=!1}Ic(this._lView[Ie],this._lView)}onDestroy(e){Ya(this._lView,e)}markForCheck(){Hf(this._cdRefInjectingView||this._lView,4)}detach(){this._lView[Ne]&=-129}reattach(){Xa(this._lView),this._lView[Ne]|=128}detectChanges(){this._lView[Ne]|=1024,wy(this._lView)}checkNoChanges(){}attachToViewContainerRef(){if(this._appRef)throw new je(902,!1);this._attachedToViewContainer=!0}detachFromAppRef(){this._appRef=null;let e=vo(this._lView),t=this._lView[yi];t!==null&&!e&&Df(t,this._lView),ly(this._lView[Ie],this._lView)}attachToAppRef(e){if(this._attachedToViewContainer)throw new je(902,!1);this._appRef=e;let t=vo(this._lView),i=this._lView[yi];i!==null&&!t&&Ry(i,this._lView),Xa(this._lView)}};var Us=(()=>{class n{_declarationLView;_declarationTContainer;elementRef;static __NG_ELEMENT_ID__=bb;constructor(t,i,r){this._declarationLView=t,this._declarationTContainer=i,this.elementRef=r}get ssrId(){return this._declarationTContainer.tView?.ssrId||null}createEmbeddedView(t,i){return this.createEmbeddedViewImpl(t,i)}createEmbeddedViewImpl(t,i,r){let o=Bf(this._declarationLView,this._declarationTContainer,t,{embeddedViewInjector:i,dehydratedView:r});return new wo(o)}}return n})();function bb(){return zf(Pn(),ot())}function zf(n,e){return n.type&4?new Us(e,n,Co(n,e)):null}function Rc(n,e,t,i,r){let o=n.data[e];if(o===null)o=Mb(n,e,t,i,r),Cg()&&(o.flags|=32);else if(o.type&64){o.type=t,o.value=i,o.attrs=r;let s=Mg();o.injectorIndex=s===null?-1:s.injectorIndex}return _o(o,!0),o}function Mb(n,e,t,i,r){let o=Cd(),s=Id(),a=s?o:o&&o.parent,c=n.data[e]=Tb(n,a,t,e,i,r);return wb(n,c,o,s),c}function wb(n,e,t,i){n.firstChild===null&&(n.firstChild=e),t!==null&&(i?t.child==null&&e.parent!==null&&(t.child=e):t.next===null&&(t.next=e,e.prev=t))}function Tb(n,e,t,i,r,o){let s=e?e.injectorIndex:-1,a=0;return bg()&&(a|=128),{type:t,index:i,insertBeforeIndex:null,injectorIndex:s,directiveStart:-1,directiveEnd:-1,directiveStylingLast:-1,componentOffset:-1,controlDirectiveIndex:-1,customControlIndex:-1,propertyBindings:null,flags:a,providerIndexes:0,value:r,namespace:Ld(),attrs:o,mergedAttrs:null,localNames:null,initialInputs:null,inputs:null,hostDirectiveInputs:null,outputs:null,hostDirectiveOutputs:null,directiveToIndex:null,tView:null,next:null,prev:null,projectionNext:null,child:null,parent:e,projection:null,styles:null,stylesWithoutHost:null,residualStyles:void 0,classes:null,classesWithoutHost:null,residualClasses:void 0,classBindings:0,styleBindings:0}}function Cb(n){let e=n[gd]??[],i=n[Tt][Mt],r=[];for(let o of e)o.data[qv]!==void 0?r.push(o):Ib(o,i);n[gd]=r}function Ib(n,e){let t=0,i=n.firstChild;if(i){let r=n.data[$v];for(;t<r;){let o=KE(i);iy(e,i,!1),i=o,t++}}}var Ab=()=>null,Db=()=>null;function tf(n,e){return Ab(n,e)}function Rb(n,e,t){return Db(n,e,t)}var Ny=class{},Ar=class{};var Py=(()=>{class n{static \u0275prov=gt({token:n,providedIn:"root",factory:()=>null})}return n})();function Ly(n){return n.debugInfo?.className||n.type.name||null}var dc={},_c=class{injector;parentInjector;constructor(e,t){this.injector=e,this.parentInjector=t}get(e,t,i){let r=this.injector.get(e,dc,i);return r!==dc||t===dc?r:this.parentInjector.get(e,t,i)}};function Ao(n,e,t){if(t===si)return!1;let i=n[e];return Object.is(i,t)?!1:(n[e]=t,!0)}function fc(n,e,t){return function i(r){let o=i.__ngNativeEl__;o!==void 0&&nS(r,o);let s=Gi(n)?ri(n.index,e):e;Hf(s,5);let a=e[Nt],c=lv(e,a,t,r),l=i.__ngNextListenerFn__;for(;l;)c=lv(e,a,l,r)&&c,l=l.__ngNextListenerFn__;return c}}function lv(n,e,t,i){let r=Ce(null);try{return vt(st.OutputStart,e,t),t(i)!==!1}catch(o){return rb(n,o),!1}finally{vt(st.OutputEnd,e,t),Ce(r)}}function Oy(n,e,t,i,r,o,s,a){let c=ja(n),l=!1,u=null;if(!i&&c&&(u=Pb(e,t,o,n.index)),u!==null){let f=u.__ngLastListenerFn__||u;f.__ngNextListenerFn__=s,u.__ngLastListenerFn__=s,l=!0}else{let f=Nn(n,t),h=i?i(f):f;rS(t,h,o,a),i||(a.__ngNativeEl__=f);let p=r.listen(h,o,a);if(!Nb(o)){let v=i?E=>i(jt(E[n.index])):n.index;ky(v,e,t,o,a,p,!1)}}return l}function Nb(n){return n.startsWith("animation")||n.startsWith("transition")}function Pb(n,e,t,i){let r=n.cleanup;if(r!=null)for(let o=0;o<r.length-1;o+=2){let s=r[o];if(s===t&&r[o+1]===i){let a=e[mo],c=r[o+2];return a&&a.length>c?a[c]:null}typeof s=="string"&&(o+=2)}return null}function ky(n,e,t,i,r,o,s){let a=e.firstCreatePass?bd(e):null,c=Sd(t),l=c.length;c.push(r,o),a&&a.push(i,n,l,(l+1)*(s?-1:1))}function uv(n,e,t,i,r,o){let s=e[t],a=e[Ie],l=a.data[t].outputs[i],f=s[l].subscribe(o);ky(n.index,a,e,r,o,f,!0)}var nf=Symbol("BINDING");var Rr=new Je("");function xc(n,e,t){let i=t?n.styles:null,r=t?n.classes:null,o=0;if(e!==null)for(let s=0;s<e.length;s++){let a=e[s];if(typeof a=="number")o=a;else if(o==1)r=Da(r,a);else if(o==2){let c=a,l=e[++s];i=Da(i,c+": "+l+";")}}t?n.styles=i:n.stylesWithoutHost=i,t?n.classes=r:n.classesWithoutHost=r}function Fy(n,e=0){let t=ot();if(t===null)return ft(n,e);let i=Pn();return kv(i,t,xn(n),e)}function Lb(n,e,t,i,r){let o=i===null?null:{"":-1},s=r(n,t);if(s!==null){let a=s,c=null,l=null;for(let u of s)if(u.resolveHostDirectives!==null){[a,c,l]=u.resolveHostDirectives(s);break}Fb(n,e,t,a,o,c,l)}o!==null&&i!==null&&Ob(t,i,o)}function Ob(n,e,t){let i=n.localNames=[];for(let r=0;r<e.length;r+=2){let o=t[e[r+1]];if(o==null)throw new je(-301,!1);i.push(e[r],o)}}function kb(n,e,t){e.componentOffset=t,(n.components??=[]).push(e.index)}function Fb(n,e,t,i,r,o,s){let a=i.length,c=null;for(let h=0;h<a;h++){let p=i[h];c===null&&br(p)&&(c=p,kb(n,t,h)),jE(Nv(t,e),n,p.type)}Gb(t,n.data.length,a),c?.viewProvidersResolver&&c.viewProvidersResolver(c);for(let h=0;h<a;h++){let p=i[h];p.providersResolver&&p.providersResolver(p)}let l=!1,u=!1,f=fy(n,e,a,null);a>0&&(t.directiveToIndex=new Map);for(let h=0;h<a;h++){let p=i[h];if(t.mergedAttrs=wc(t.mergedAttrs,p.hostAttrs),Bb(n,t,e,f,p),zb(f,p,r),s!==null&&s.has(p)){let[E,m]=s.get(p);t.directiveToIndex.set(p.type,[f,E+t.directiveStart,m+t.directiveStart])}else(o===null||!o.has(p))&&t.directiveToIndex.set(p.type,f);p.contentQueries!==null&&(t.flags|=4),(p.hostBindings!==null||p.hostAttrs!==null||p.hostVars!==0)&&(t.flags|=64);let v=p.type.prototype;!l&&(v.ngOnChanges||v.ngOnInit||v.ngDoCheck)&&((n.preOrderHooks??=[]).push(t.index),l=!0),!u&&(v.ngOnChanges||v.ngDoCheck)&&((n.preOrderCheckHooks??=[]).push(t.index),u=!0),f++}Ub(n,t,o)}function Ub(n,e,t){for(let i=e.directiveStart;i<e.directiveEnd;i++){let r=n.data[i];if(t===null||!t.has(r))dv(0,e,r,i),dv(1,e,r,i),hv(e,i,!1);else{let o=t.get(r);fv(0,e,o,i),fv(1,e,o,i),hv(e,i,!0)}}}function dv(n,e,t,i){let r=n===0?t.inputs:t.outputs;for(let o in r)if(Object.hasOwn(r,o)){let s;n===0?(s=e.inputs??={},Uy(e,o)):s=e.outputs??={},s[o]??=[],s[o].push(i)}}function fv(n,e,t,i){let r=n===0?t.inputs:t.outputs;for(let o in r)if(Object.hasOwn(r,o)){let s=r[o],a;n===0?(a=e.hostDirectiveInputs??={},Uy(e,s)):a=e.hostDirectiveOutputs??={},a[s]??=[],a[s].push(i,o)}}function Uy(n,e){e==="class"?n.flags|=8:e==="style"&&(n.flags|=16)}function hv(n,e,t){let{attrs:i,inputs:r,hostDirectiveInputs:o}=n;if(i===null||!t&&r===null||t&&o===null||wf(n)){n.initialInputs??=[],n.initialInputs.push(null);return}let s=null,a=0;for(;a<i.length;){let c=i[a];if(c===0){a+=4;continue}else if(c===5){a+=2;continue}else if(typeof c=="number")break;if(!t&&Object.hasOwn(r,c)){let l=r[c];for(let u of l)if(u===e){s??=[],s.push(c,i[a+1]);break}}else if(t&&Object.hasOwn(o,c)){let l=o[c];for(let u=0;u<l.length;u+=2)if(l[u]===e){s??=[],s.push(l[u+1],i[a+1]);break}}a+=2}n.initialInputs??=[],n.initialInputs.push(s)}function Bb(n,e,t,i,r){n.data[i]=r;let o=r.factory||(r.factory=uo(r.type,!0)),s=new Os(o,br(r),Fy,null);n.blueprint[i]=s,t[i]=s,Hb(n,e,i,fy(n,t,r.hostVars,si),r)}function Hb(n,e,t,i,r){let o=r.hostBindings;if(o){let s=n.hostBindingOpCodes;s===null&&(s=n.hostBindingOpCodes=[]);let a=~e.index;Vb(s)!=a&&s.push(a),s.push(t,i,o)}}function Vb(n){let e=n.length;for(;e>0;){let t=n[--e];if(typeof t=="number"&&t<0)return t}return 0}function zb(n,e,t){if(t){if(e.exportAs)for(let i=0;i<e.exportAs.length;i++)t[e.exportAs[i]]=n;br(e)&&(t[""]=n)}}function Gb(n,e,t){n.flags|=1,n.directiveStart=e,n.directiveEnd=e+t,n.providerIndexes=e}function By(n,e,t,i,r,o,s,a){let c=e[Ie],l=c.consts,u=ji(l,s),f=Rc(c,n,t,i,u);return o&&Lb(c,e,f,ji(l,a),r),f.mergedAttrs=wc(f.mergedAttrs,f.attrs),f.attrs!==null&&xc(f,f.attrs,!1),f.mergedAttrs!==null&&xc(f,f.mergedAttrs,!0),c.queries!==null&&c.queries.elementStart(c,f),f}function Hy(n,e){PE(n,e),vd(e)&&n.queries.elementEnd(e)}function jb(n,e,t,i,r,o){let s=e.consts,a=ji(s,r),c=Rc(e,n,t,i,a);if(c.mergedAttrs=wc(c.mergedAttrs,c.attrs),o!=null){let l=ji(s,o);c.localNames=[];for(let u=0;u<l.length;u+=2)c.localNames.push(l[u],-1)}return c.attrs!==null&&xc(c,c.attrs,!1),c.mergedAttrs!==null&&xc(c,c.mergedAttrs,!0),e.queries!==null&&e.queries.elementStart(e,c),c}var Gf="en-US";function Wb(){return typeof $localize<"u"&&$localize.locale||Gf}var jf=new Je("",{factory:()=>ce(jf,{optional:!0,skipSelf:!0})||Wb()});var Vy=typeof ShadowRoot<"u",$b=typeof Document<"u";function qb(n){return Object.keys(n).map(e=>{let[t,i,r]=n[e],o={propName:t,templateName:e,isSignal:(i&Dc.SignalBased)!==0};return r&&(o.transform=r),o})}function Xb(n){return Object.keys(n).map(e=>({propName:n[e],templateName:e}))}function Yb(n,e,t){let i=e instanceof Bn?e:e?.injector;return i&&n.getStandaloneInjector!==null&&(i=n.getStandaloneInjector(i)||i),i?new _c(t,i):t}function Zb(n){let e=n.get(Ar,null);if(e===null)throw new je(407,!1);let t=n.get(Py,null),i=n.get(gr,null),r=n.get(Io,null,{optional:!0});return{rendererFactory:e,sanitizer:t,changeDetectionScheduler:i,ngReflect:!1,tracingService:r,locale:n.get(jf,Gf)}}function Kb(n,e,t){let i=zy(n);return ty(e,i,i==="svg"?Ts:i==="math"?yd:t)}function Jb(n){if((n&&"localName"in n&&typeof n.localName=="string"?n.localName:n?.tagName)?.toLowerCase()==="script")throw new je(905,!1)}function zy(n){return(n.selectors[0][0]||"div").toLowerCase()}var Bs=class{componentDef;ngModule;selector;componentType;ngContentSelectors;isBoundToModule;cachedInputs=null;cachedOutputs=null;get inputs(){return this.cachedInputs??=qb(this.componentDef.inputs),this.cachedInputs}get outputs(){return this.cachedOutputs??=Xb(this.componentDef.outputs),this.cachedOutputs}constructor(e,t){this.componentDef=e,this.ngModule=t,this.componentType=e.type,this.selector=sy(e.selectors),this.ngContentSelectors=e.ngContentSelectors??[],this.isBoundToModule=!!t}create(e,t,i,r,o,s,a,c){vt(st.DynamicComponentStart);let l=Ce(null);try{let u=this.componentDef,f=Yb(u,r||this.ngModule,e),h=Zb(f),p=h.tracingService;return p&&p.componentCreate?p.componentCreate(Ly(u),()=>this.createComponentRef(h,f,t,i,o,s,a,c),u.type):this.createComponentRef(h,f,t,i,o,s,a,c)}finally{Ce(l)}}createComponentRef(e,t,i,r,o,s,a,c){let l=this.componentDef,u=Qb(r,l,s,o,c),f=e.rendererFactory.createRenderer(null,l),h=r?qS(f,r,l.encapsulation,t):Kb(l,f,a??null);Jb(h);let p=t.get(Rr,null),v=eM(h,()=>t.get(ht,null)??Wv());p&&p.addHost(v);let E=s?.some(pv)||o?.some(C=>typeof C!="function"&&C.bindings.some(pv)),m=Lf(null,u,null,512|dy(l),null,null,e,f,t,null,Zd(h,t,!0));p&&Vy&&v instanceof ShadowRoot&&Ya(m,()=>{p.removeHost(v)}),m[en]=h,Ja(m);let g=null;try{let C=By(en,m,2,"#host",()=>u.directiveRegistry,!0,0);ry(f,h,C),bo(h,m),gy(u,m,C),g=ri(C.index,m),r&&(g[_r]=Zd(h,g[ni])),(C.flags&64)===64&&vy(u,m,C),Kv(u,C,m),Hy(u,C),i!==void 0&&nM(C,this.ngContentSelectors,i),m[Nt]=g[Nt],Uf(u,m,null)}catch(C){throw g!==null&&Xd(g),Xd(m),C}finally{vt(st.DynamicComponentEnd),Qa()}return new Ec(this.componentType,m,!!E)}};function Qb(n,e,t,i,r){let o=n?["ng-version","22.3.4"]:bS(e.selectors[0]),s=null,a=null,c=0;if(t)for(let f of t)c+=f[nf].requiredVars,f.create&&(f.targetIdx=0,(s??=[]).push(f)),f.update&&(f.targetIdx=0,(a??=[]).push(f));if(i)for(let f=0;f<i.length;f++){let h=i[f];if(typeof h!="function")for(let p of h.bindings){c+=p[nf].requiredVars;let v=f+1;p.create&&(p.targetIdx=v,(s??=[]).push(p)),p.update&&(p.targetIdx=v,(a??=[]).push(p))}}let l=[e];if(i)for(let f of i){let h=typeof f=="function"?f:f.type,p=La(h);l.push(p)}return Pf(0,null,tM(s,a),1,c,l,null,null,null,[o],null)}function eM(n,e){let t=n.getRootNode?.();return $b&&t instanceof Document?t.head:t&&Vy&&t instanceof ShadowRoot?t:e().head}function tM(n,e){return!n&&!e?null:t=>{if(t&1&&n)for(let i of n)i.create();if(t&2&&e)for(let i of e)i.update()}}function pv(n){let e=n[nf].kind;return e==="input"||e==="twoWay"}var Ec=class extends Ny{_rootLView;_hasInputBindings;instance;hostView;changeDetectorRef;componentType;location;previousInputValues=null;_tNode;constructor(e,t,i){super(),this._rootLView=t,this._hasInputBindings=i,this._tNode=$a(t[Ie],en),this.location=Co(this._tNode,t),this.instance=ri(this._tNode.index,t)[Nt],this.hostView=this.changeDetectorRef=new wo(t,void 0),this.componentType=e}setInput(e,t){this._hasInputBindings;let i=this._tNode;if(this.previousInputValues??=new Map,this.previousInputValues.has(e)&&Object.is(this.previousInputValues.get(e),t))return;let r=this._rootLView,o=Ff(i,r[Ie],r,e,t);this.previousInputValues.set(e,t);let s=ri(i.index,r);Hf(s,1)}get injector(){return new Ei(this._tNode,this._rootLView)}destroy(){this.hostView.destroy()}onDestroy(e){this.hostView.onDestroy(e)}};function nM(n,e,t){let i=n.projection=[];for(let r=0;r<e.length;r++){let o=t[r];i.push(o!=null&&o.length?Array.from(o):null)}}var Nc=(()=>{class n{static __NG_ELEMENT_ID__=iM}return n})();function iM(){let n=Pn();return Gy(n,ot())}var rf=class n extends Nc{_lContainer;_hostTNode;_hostLView;constructor(e,t,i){super(),this._lContainer=e,this._hostTNode=t,this._hostLView=i}get element(){return Co(this._hostTNode,this._hostLView)}get injector(){return new Ei(this._hostTNode,this._hostLView)}get parentInjector(){let e=Ef(this._hostTNode,this._hostLView);if(Av(e)){let t=pc(e,this._hostLView),i=hc(e),r=t[Ie].data[i+8];return new Ei(r,t)}else return new Ei(null,this._hostLView)}clear(){for(;this.length>0;)this.remove(this.length-1)}get(e){let t=mv(this._lContainer);return t!==null&&t[e]||null}get length(){return this._lContainer.length-Ct}createEmbeddedView(e,t,i){let r,o,s;typeof i=="number"?r=i:i!=null&&(r=i.index,o=i.injector,s=i.onError);let a=tf(this._lContainer,e.ssrId),c=e.createEmbeddedViewImpl(t||{},o,a);return s&&(c._lView[Ms]=s),this.insertImpl(c,r,yc(this._hostTNode,a)),c}createComponent(e,t,i,r,o,s,a){let c,l,u=t||{};c=u.index,i=u.injector,r=u.projectableNodes,o=u.environmentInjector||u.ngModuleRef,s=u.directives,a=u.bindings,l=u.onError;let f=new Bs(yr(e)),h=i||this.parentInjector;if(!o&&f.ngModule==null){let C=this.parentInjector.get(Bn,null);C&&(o=C)}let p=yr(f.componentType??{}),v=tf(this._lContainer,p?.id??null),E=v?.firstChild??null,m=f.create(h,r,E,o,s,a,this._getHostElementNamespace());return l&&(m.hostView._lView[Ms]=l),this.insertImpl(m.hostView,c,yc(this._hostTNode,v)),m}_getHostElementNamespace(){let e=jy(this._lContainer);if(!e||e.namespaceURI==null)return null;let t=sS[e.namespaceURI]??null;return t===Ts&&e.tagName?.toLowerCase()==="foreignobject"?null:t}insert(e,t){return this.insertImpl(e,t,!0)}insertImpl(e,t,i){let r=e._lView;if(gg(r)){let a=this.indexOf(e);if(a!==-1)this.detach(a);else{let c=r[Tt],l=new n(c,c[Qt],c[Tt]);l.detach(l.indexOf(e))}}let o=this._adjustIndex(t),s=this._lContainer;return Vf(s,r,o,i),e.attachToViewContainerRef(),ld(Gd(s),o,e),e}move(e,t){return this.insert(e,t)}indexOf(e){let t=mv(this._lContainer);return t!==null?t.indexOf(e):-1}remove(e){let t=this._adjustIndex(e,-1),i=Fs(this._lContainer,t);i&&(_s(Gd(this._lContainer),t),Ic(i[Ie],i))}detach(e){let t=this._adjustIndex(e,-1),i=Fs(this._lContainer,t);return i&&_s(Gd(this._lContainer),t)!=null?new wo(i):null}_adjustIndex(e,t=0){return e??this.length+t}};function mv(n){return n[ws]}function Gd(n){return n[ws]||(n[ws]=[])}function Gy(n,e){let t,i=e[n.index];return Rn(i)?t=i:(t=Dy(i,e,null,n),e[n.index]=t,Of(e,t)),oM(t,e,n,i),new rf(t,n,e)}function rM(n,e){let t=n[Mt],i=t.createComment(""),r=Nn(e,n),o=t.parentNode(r);return Ir(t,o,i,t.nextSibling(r),!1),i}function jy(n){let e=n[Tt],t=e[Mt].parentNode(n[Vi]);if(t)return t;let i=n[Qt].parent;for(;i!==null&&!(i.type&2);)i=i.parent;if(i!==null)return Nn(i,e);let r=e[yi];return r===null?null:jy(r)}var oM=cM,sM=()=>!1;function aM(n,e,t){return sM(n,e,t)}function cM(n,e,t,i){if(n[Vi])return;let r;t.type&8?r=jt(i):r=rM(e,t),n[Vi]=r}var of=class n{queryList;matches=null;constructor(e){this.queryList=e}clone(){return new n(this.queryList)}setDirty(){this.queryList.setDirty()}},sf=class n{queries;constructor(e=[]){this.queries=e}createEmbeddedView(e){let t=e.queries;if(t!==null){let i=e.contentQueries!==null?e.contentQueries[0]:t.length,r=[];for(let o=0;o<i;o++){let s=t.getByIndex(o),a=this.queries[s.indexInDeclarationView];r.push(a.clone())}return new n(r)}return null}insertView(e){this.dirtyQueriesWithMatches(e)}detachView(e){this.dirtyQueriesWithMatches(e)}finishViewCreation(e){this.dirtyQueriesWithMatches(e)}dirtyQueriesWithMatches(e){for(let t=0;t<this.queries.length;t++)$f(e,t).matches!==null&&this.queries[t].setDirty()}},af=class{flags;read;predicate;constructor(e,t,i=null){this.flags=t,this.read=i,typeof e=="string"?this.predicate=pM(e):this.predicate=e}},cf=class n{queries;constructor(e=[]){this.queries=e}elementStart(e,t){for(let i=0;i<this.queries.length;i++)this.queries[i].elementStart(e,t)}elementEnd(e){for(let t=0;t<this.queries.length;t++)this.queries[t].elementEnd(e)}embeddedTView(e){let t=null;for(let i=0;i<this.length;i++){let r=t!==null?t.length:0,o=this.getByIndex(i).embeddedTView(e,r);o&&(o.indexInDeclarationView=i,t!==null?t.push(o):t=[o])}return t!==null?new n(t):null}template(e,t){for(let i=0;i<this.queries.length;i++)this.queries[i].template(e,t)}getByIndex(e){return this.queries[e]}get length(){return this.queries.length}track(e){this.queries.push(e)}},lf=class n{metadata;matches=null;indexInDeclarationView=-1;crossesNgTemplate=!1;_declarationNodeIndex;_appliesToNextNode=!0;constructor(e,t=-1){this.metadata=e,this._declarationNodeIndex=t}elementStart(e,t){this.isApplyingToNode(t)&&this.matchTNode(e,t)}elementEnd(e){this._declarationNodeIndex===e.index&&(this._appliesToNextNode=!1)}template(e,t){this.elementStart(e,t)}embeddedTView(e,t){return this.isApplyingToNode(e)?(this.crossesNgTemplate=!0,this.addMatch(-e.index,t),new n(this.metadata)):null}isApplyingToNode(e){if(this._appliesToNextNode&&(this.metadata.flags&1)!==1){let t=this._declarationNodeIndex,i=e.parent;for(;i!==null&&i.type&8&&i.index!==t;)i=i.parent;return t===(i!==null?i.index:-1)}return this._appliesToNextNode}matchTNode(e,t){let i=this.metadata.predicate;if(Array.isArray(i))for(let r=0;r<i.length;r++){let o=i[r];this.matchTNodeWithReadOption(e,t,lM(t,o)),this.matchTNodeWithReadOption(e,t,uc(t,e,o,!1,!1))}else i===Us?t.type&4&&this.matchTNodeWithReadOption(e,t,-1):this.matchTNodeWithReadOption(e,t,uc(t,e,i,!1,!1))}matchTNodeWithReadOption(e,t,i){if(i!==null){let r=this.metadata.read;if(r!==null)if(r===Wn||r===Nc||r===ti||r===Us&&t.type&4)this.addMatch(t.index,-2);else{let o=uc(t,e,r,!1,!1);o!==null&&this.addMatch(t.index,o)}else this.addMatch(t.index,i)}}addMatch(e,t){this.matches===null?this.matches=[e,t]:this.matches.push(e,t)}};function lM(n,e){let t=n.localNames;if(t!==null){for(let i=0;i<t.length;i+=2)if(t[i]===e)return t[i+1]}return null}function uM(n,e){return n.type&11?Co(n,e):n.type&4?zf(n,e):null}function dM(n,e,t,i){return t===-1?uM(e,n):t===-2?fM(n,e,i):mc(n,n[Ie],t,e)}function fM(n,e,t){if(t===Wn)return Co(e,n);if(t===Us)return zf(e,n);if(t===Nc)return Gy(e,n);if(t===ti)return new Ei(e,n)}function Wy(n,e,t,i){let r=e[ii].queries[i];if(r.matches===null){let o=n.data,s=t.matches,a=[];for(let c=0;s!==null&&c<s.length;c+=2){let l=s[c];if(l<0)a.push(null);else{let u=o[l];a.push(dM(e,u,s[c+1],t.metadata.read))}}r.matches=a}return r.matches}function uf(n,e,t,i){let r=n.queries.getByIndex(t),o=r.matches;if(o!==null){let s=Wy(n,e,r,t);for(let a=0;a<o.length;a+=2){let c=o[a];if(c>0)i.push(s[a/2]);else{let l=o[a+1],u=e[-c];for(let f=Ct;f<u.length;f++){let h=u[f];h[yi]===h[Tt]&&uf(h[Ie],h,l,i)}if(u[Sr]!==null){let f=u[Sr];for(let h=0;h<f.length;h++){let p=f[h];uf(p[Ie],p,l,i)}}}}}return i}function Wf(n,e){return n[ii].queries[e].queryList}function hM(n,e,t){let i=new gc((t&4)===4);return _g(n,e,i,i.destroy),(e[ii]??=new sf).queries.push(new of(i))-1}function $y(n,e,t){let i=bn();return i.firstCreatePass&&(mM(i,new af(n,e,t),-1),(e&2)===2&&(i.staticViewQueries=!0)),hM(i,ot(),e)}function pM(n){return n.split(",").map(e=>e.trim())}function mM(n,e,t){n.queries===null&&(n.queries=new cf),n.queries.track(new lf(e,t))}function $f(n,e){return n.queries.getByIndex(e)}function qy(n,e){let t=n[Ie],i=$f(t,e);return i.crossesNgTemplate?uf(t,n,e,[]):Wy(t,n,i,e)}function Xy(n,e,t){let i,r=fs(()=>{i._dirtyCounter();let o=vM(i,n);if(e&&o===void 0)throw new je(-951,!1);return o});return i=r[Kt],i._dirtyCounter=It(0),i._flatValue=void 0,r}function Yy(n){return Xy(!0,!1,n)}function Zy(n){return Xy(!0,!0,n)}function gM(n,e){let t=n[Kt];t._lView=ot(),t._queryIndex=e,t._queryList=Wf(t._lView,e),t._queryList.onDirty(()=>t._dirtyCounter.update(i=>i+1))}function vM(n,e){let t=n._lView,i=n._queryIndex;if(t===void 0||i===void 0||t[Ne]&4)return e?void 0:Un;let r=Wf(t,i),o=qy(t,i);return r.reset(o,Bv),e?r.first:r._changesDetected||n._flatValue===void 0?n._flatValue=r.toArray():n._flatValue}function qf(n){return!!n&&typeof n.then=="function"}function Ky(n){return!!n&&typeof n.subscribe=="function"}var Sc=class{};var Hs=class extends Sc{injector;instance=null;constructor(e){super();let t=new mr([...e.providers,{provide:Sc,useValue:this}],e.parent||Ss(),e.debugName,new Set(["environment"]));this.injector=t,e.runEnvironmentInitializers&&t.resolveInjectorInitializers()}destroy(){this.injector.destroy()}onDestroy(e){this.injector.onDestroy(e)}};function Jy(n,e,t=null){return new Hs({providers:n,parent:e,debugName:t,runEnvironmentInitializers:!0}).injector}var yM=(()=>{class n{_injector;cachedInjectors=new Map;constructor(t){this._injector=t}getOrCreateStandaloneInjector(t){if(!t.standalone)return null;if(!this.cachedInjectors.has(t)){let i=fd(!1,t.type),r=i.length>0?Jy([i],this._injector,""):null;this.cachedInjectors.set(t,r)}return this.cachedInjectors.get(t)}ngOnDestroy(){try{for(let t of this.cachedInjectors.values())t!==null&&t.destroy()}finally{this.cachedInjectors.clear()}}static \u0275prov=gt({token:n,providedIn:"environment",factory:()=>new n(ft(Bn))})}return n})();function $e(n){return xf(()=>{let e=Qy(n),t=Ht(Ot({},e),{decls:n.decls,vars:n.vars,template:n.template,consts:n.consts||null,ngContentSelectors:n.ngContentSelectors,onPush:n.changeDetection!==Sf.Eager,directiveDefs:null,pipeDefs:null,dependencies:e.standalone&&n.dependencies||null,getStandaloneInjector:e.standalone?r=>r.get(yM).getOrCreateStandaloneInjector(t):null,getExternalStyles:null,data:n.data||{},encapsulation:n.encapsulation||jn.Emulated,styles:n.styles||Un,_:null,schemas:n.schemas||null,tView:null,id:""});e.standalone&&Af("NgStandalone"),e_(t);let i=n.dependencies;return t.directiveDefs=gv(i,_M),t.pipeDefs=gv(i,eg),t.id=SM(t),t})}function _M(n){return yr(n)||La(n)}function xM(n,e){if(n==null)return Ha;let t={};for(let i in n)if(Object.hasOwn(n,i)){let r=n[i],o,s,a,c;Array.isArray(r)?(a=r[0],o=r[1],s=r[2]??o,c=r[3]||null):(o=r,s=r,a=Dc.None,c=null),t[o]=[i,a,c],e[o]=s}return t}function EM(n){if(n==null)return Ha;let e={};for(let t in n)Object.hasOwn(n,t)&&(e[n[t]]=t);return e}function Nr(n){return xf(()=>{let e=Qy(n);return e_(e),e})}function Qy(n){let e={};return{type:n.type,providersResolver:null,viewProvidersResolver:null,factory:null,hostBindings:n.hostBindings||null,hostVars:n.hostVars||0,hostAttrs:n.hostAttrs||null,contentQueries:n.contentQueries||null,declaredInputs:e,inputConfig:n.inputs||Ha,exportAs:n.exportAs||null,standalone:n.standalone??!0,selectors:n.selectors||Un,viewQuery:n.viewQuery||null,features:n.features||null,setInput:null,resolveHostDirectives:null,hostDirectives:null,controlDef:null,signalFormsInputPresence:null,inputs:xM(n.inputs,e),outputs:EM(n.outputs),debugInfo:null}}function e_(n){n.features?.forEach(e=>e(n))}function gv(n,e){return n?()=>{let t=typeof n=="function"?n():n,i=[];for(let r of t){let o=e(r);o!==null&&i.push(o)}return i}:null}function SM(n){let e=0,t=typeof n.consts=="function"?"":n.consts,i=[n.selectors,n.ngContentSelectors,n.hostVars,n.hostAttrs,t,n.vars,n.decls,n.encapsulation,n.standalone,n.exportAs,JSON.stringify(n.inputs),JSON.stringify(n.outputs),Object.getOwnPropertyNames(n.type.prototype),!!n.contentQueries,!!n.viewQuery];for(let o of i.join("|"))e=Math.imul(31,e)+o.charCodeAt(0)<<0;return e+=2147483648,"c"+e}var t_=new Je("");var Xf=(()=>{class n{resolve;reject;initialized=!1;done=!1;donePromise=new Promise((t,i)=>{this.resolve=t,this.reject=i});appInits=ce(t_,{optional:!0})??[];injector=ce(ti);destroyRef=ce(gi);constructor(){}runInitializers(){if(this.initialized)return;let t=[];for(let r of this.appInits){if(this.destroyRef.destroyed)break;let o=Va(this.injector,r);if(qf(o))t.push(o);else if(Ky(o)){let s=new Promise((a,c)=>{let l=!1,u,f=()=>{l=!0,u?.(),u=void 0},h=o.subscribe({complete:()=>{f(),a()},error:p=>{f(),c(p)}});l||(this.destroyRef.destroyed?(h?.unsubscribe?.(),f(),a()):u=this.destroyRef.onDestroy(()=>{h?.unsubscribe?.(),f(),a()}))});t.push(s)}}let i=()=>{this.done=!0,this.resolve()};if(this.destroyRef.destroyed)t.length>0&&Promise.all(t).catch(()=>{}),this.resolve();else if(t.length===0)i();else{let r=this.destroyRef.onDestroy(()=>{this.resolve()});Promise.all(t).then(()=>{r(),this.destroyRef.destroyed||i()}).catch(o=>{r(),this.destroyRef.destroyed||this.reject(o)})}this.initialized=!0}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Tc({token:n,factory:n.\u0275fac})}return n})();function bM(n,e,t,i,r,o,s,a){if(t.firstCreatePass){n.mergedAttrs=wc(n.mergedAttrs,n.attrs);let u=n.tView=Pf(2,n,r,o,s,t.directiveRegistry,t.pipeRegistry,null,t.schemas,t.consts,null);t.queries!==null&&(t.queries.template(t,n),u.queries=t.queries.embeddedTView(n))}a&&(n.flags|=a),_o(n,!1);let c=MM(t,e,n,i);tc()&&Rf(t,e,c,n),bo(c,e);let l=Dy(c,e,c,n);e[i+en]=l,Of(e,l),aM(l,n,e)}function vv(n,e,t,i,r,o,s,a,c,l,u){let f=t+en,h;if(e.firstCreatePass){if(h=Rc(e,f,4,s||null,a||null),l!=null){let p=ji(e.consts,l);h.localNames=[];for(let v=0;v<p.length;v+=2)h.localNames.push(p[v],-1)}}else h=e.data[f];return bM(h,n,e,t,i,r,o,c),l!=null&&kf(n,h,u),h}var MM=wM;function wM(n,e,t,i){return nc(!0),e[Mt].createComment("")}var Yf=new Je("");var n_=new Je("");function i_(){Cu(n=>{let e="";throw new je(-600,e)})}var TM=10;var Pc=(()=>{class n{_runningTick=!1;_destroyed=!1;_destroyListeners=[];_views=[];internalErrorHandler=ce(Cr);afterRenderManager=ce(ay);zonelessEnabled=ce(Ns);rootEffectScheduler=ce(sc);dirtyFlags=0;tracingSnapshot=null;allTestViews=new Set;autoDetectTestViews=new Set;includeAllTestViews=!1;afterTick=new An;get allViews(){return[...(this.includeAllTestViews?this.allTestViews:this.autoDetectTestViews).keys(),...this._views]}get destroyed(){return this._destroyed}componentTypes=[];components=[];internalPendingTask=ce(xo);get isStable(){return this.internalPendingTask.hasPendingTasksObservable.pipe(Bu(t=>!t))}constructor(){ce(Io,{optional:!0})}whenStable(){let t;return new Promise(i=>{t=this.isStable.subscribe({next:r=>{r&&i()}})}).finally(()=>{t.unsubscribe()})}_injector=ce(Bn);_rendererFactory=null;get injector(){return this._injector}bootstrap(t,i){return this.bootstrapImpl(t,i)}bootstrapImpl(t,i,r=ti.NULL){return this._injector.get(En).run(()=>{if(vt(st.BootstrapComponentStart),!this._injector.get(Xf).done){let g="";throw new je(405,g)}let a=yr(t),c=this._injector.get(Sc),l=new Bs(a,c);this.componentTypes.push(t);let{hostElement:u,directives:f,bindings:h}=CM(i),p=u||l.selector,v=l.create(r,[],p,c.injector,f,h),E=v.location.nativeElement,m=v.injector.get(Yf,null);return m?.registerApplication(E),v.onDestroy(()=>{this.detachView(v.hostView),Ls(this.components,v),m?.unregisterApplication(E)}),this._loadComponent(v),vt(st.BootstrapComponentEnd,v),v})}tick(){this.zonelessEnabled||(this.dirtyFlags|=1),this._tick()}_tick(){vt(st.ChangeDetectionStart),this.tracingSnapshot!==null?this.tracingSnapshot.run(If.CHANGE_DETECTION,this.tickImpl):this.tickImpl()}tickImpl=()=>{if(this._runningTick)throw vt(st.ChangeDetectionEnd),new je(101,!1);let t=Ce(null);try{this._runningTick=!0,this.synchronize()}finally{this._runningTick=!1,this.tracingSnapshot?.dispose(),this.tracingSnapshot=null,Ce(t),this.afterTick.next(),vt(st.ChangeDetectionEnd)}};synchronize(){this._rendererFactory===null&&!this._injector.destroyed&&(this._rendererFactory=this._injector.get(Ar,null,{optional:!0}));let t=0;for(;this.dirtyFlags!==0&&t++<TM;){vt(st.ChangeDetectionSyncStart);try{this.synchronizeOnce()}finally{vt(st.ChangeDetectionSyncEnd)}}}synchronizeOnce(){this.dirtyFlags&16&&(this.dirtyFlags&=-17,this.rootEffectScheduler.flush());let t=!1;if(this.dirtyFlags&7){let i=!!(this.dirtyFlags&1);this.dirtyFlags&=-8,this.dirtyFlags|=8;for(let{_lView:r}of this.allViews){if(!i&&!Cs(r))continue;let o=i&&!this.zonelessEnabled?0:1;wy(r,o),t=!0}if(this.dirtyFlags&=-5,this.syncDirtyFlagsWithViews(),this.dirtyFlags&23)return}t||(this._rendererFactory?.begin?.(),this._rendererFactory?.end?.()),this.dirtyFlags&8&&(this.dirtyFlags&=-9,this.afterRenderManager.execute()),this.syncDirtyFlagsWithViews()}syncDirtyFlagsWithViews(){if(this.allViews.some(({_lView:t})=>Cs(t))){this.dirtyFlags|=2;return}else this.dirtyFlags&=-8}attachView(t){let i=t;this._views.push(i),i.attachToAppRef(this)}detachView(t){let i=t;Ls(this._views,i),i.detachFromAppRef()}_loadComponent(t){this.attachView(t.hostView);try{this.tick()}catch(r){this.internalErrorHandler(r)}this.components.push(t),this._injector.get(n_,[]).forEach(r=>r(t))}ngOnDestroy(){if(!this._destroyed)try{this._destroyListeners.forEach(t=>t()),this._views.slice().forEach(t=>t.destroy())}finally{this._destroyed=!0,this._views=[],this._destroyListeners=[],this.tracingSnapshot?.dispose(),this.tracingSnapshot=null}}onDestroy(t){return this._destroyListeners.push(t),()=>Ls(this._destroyListeners,t)}destroy(){if(this._destroyed)throw new je(406,!1);let t=this._injector;t.destroy&&!t.destroyed&&t.destroy()}get viewCount(){return this._views.length}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Tc({token:n,factory:n.\u0275fac})}return n})();function CM(n){return n===void 0||typeof n=="string"||n instanceof Element?{hostElement:n}:n}function Ls(n,e){let t=n.indexOf(e);t>-1&&n.splice(t,1)}function bi(n,e,t,i){let r=ot(),o=Is();if(Ao(r,o,e)){let s=bn(),a=Pd();nb(a,r,n,e,t,i)}return bi}var df=class{destroy(e){}updateValue(e,t){}swap(e,t){let i=Math.min(e,t),r=Math.max(e,t),o=this.detach(r);if(r-i>1){let s=this.detach(i);this.attach(i,o),this.attach(r,s)}else this.attach(i,o)}move(e,t){this.attach(t,this.detach(e))}};function jd(n,e,t,i,r){return n===t&&Object.is(e,i)?1:Object.is(r(n,e),r(t,i))?-1:0}function IM(n,e,t,i){let r,o,s=0,a=n.length-1,c=void 0;if(Array.isArray(e)){Ce(i);let l=e.length-1;for(Ce(null);s<=a&&s<=l;){let u=n.at(s),f=e[s],h=jd(s,u,s,f,t);if(h!==0){h<0&&n.updateValue(s,f),s++;continue}let p=n.at(a),v=e[l],E=jd(a,p,l,v,t);if(E!==0){E<0&&n.updateValue(a,v),a--,l--;continue}let m=t(s,u),g=t(a,p),C=t(s,f);if(Object.is(C,g)){let M=t(l,v);Object.is(M,m)?(n.swap(s,a),n.updateValue(a,v),l--,a--):n.move(a,s),n.updateValue(s,f),s++;continue}if(r??=new bc,o??=_v(n,s,a,t),ff(n,r,s,C))n.updateValue(s,f),s++,a++;else if(o.has(C))r.set(m,n.detach(s)),a--;else{let M=n.create(s,e[s]);n.attach(s,M),s++,a++}}for(;s<=l;)yv(n,r,t,s,e[s]),s++}else if(e!=null){Ce(i);let l=e[Symbol.iterator],u=typeof l=="function"?l.call(e):null;if(Ce(null),u===null)throw new je(-957,!1);let f=u.next();for(;!f.done&&s<=a;){let h=n.at(s),p=f.value,v=jd(s,h,s,p,t);if(v!==0)v<0&&n.updateValue(s,p),s++,f=u.next();else{r??=new bc,o??=_v(n,s,a,t);let E=t(s,p);if(ff(n,r,s,E))n.updateValue(s,p),s++,a++,f=u.next();else if(!o.has(E))n.attach(s,n.create(s,p)),s++,a++,f=u.next();else{let m=t(s,h);r.set(m,n.detach(s)),a--}}}for(;!f.done;)yv(n,r,t,n.length,f.value),f=u.next()}for(;s<=a;)n.destroy(n.detach(a--));r?.forEach(l=>{n.destroy(l)})}function ff(n,e,t,i){return e!==void 0&&e.has(i)?(n.attach(t,e.get(i)),e.delete(i),!0):!1}function yv(n,e,t,i,r){if(ff(n,e,i,t(i,r)))n.updateValue(i,r);else{let o=n.create(i,r);n.attach(i,o)}}function _v(n,e,t,i){let r=new Set;for(let o=e;o<=t;o++)r.add(i(o,n.at(o)));return r}var bc=class{kvMap=new Map;_vMap=void 0;has(e){return this.kvMap.has(e)}delete(e){if(!this.has(e))return!1;let t=this.kvMap.get(e);return this._vMap!==void 0&&this._vMap.has(t)?(this.kvMap.set(e,this._vMap.get(t)),this._vMap.delete(t)):this.kvMap.delete(e),!0}get(e){return this.kvMap.get(e)}set(e,t){if(this.kvMap.has(e)){let i=this.kvMap.get(e);this._vMap===void 0&&(this._vMap=new Map);let r=this._vMap;for(;r.has(i);)i=r.get(i);r.set(i,t)}else this.kvMap.set(e,t)}forEach(e){for(let[t,i]of this.kvMap)if(e(i,t),this._vMap!==void 0){let r=this._vMap;for(;r.has(i);)i=r.get(i),e(i,t)}}};var hf=class{lContainer;$implicit;$index;constructor(e,t,i){this.lContainer=e,this.$implicit=t,this.$index=i}get $count(){return this.lContainer.length-Ct}};function Lc(n){return n}var pf=class{hasEmptyBlock;trackByFn;liveCollection;constructor(e,t,i){this.hasEmptyBlock=e,this.trackByFn=t,this.liveCollection=i}};function Mi(n,e,t,i,r,o,s,a,c,l,u,f,h){Af("NgControlFlow");let p=ot(),v=bn(),E=c!==void 0,m=ot(),g=a?s.bind(m[an][Nt]):s,C=new pf(E,g);m[en+n]=C,vv(p,v,n+1,e,t,i,r,ji(v.consts,o),256),E&&vv(p,v,n+2,c,l,u,f,ji(v.consts,h),512)}var mf=class extends df{lContainer;hostLView;templateTNode;operationsCounter=void 0;needsIndexUpdate=!1;constructor(e,t,i){super(),this.lContainer=e,this.hostLView=t,this.templateTNode=i}get length(){return this.lContainer.length-Ct}at(e){return this.getLView(e)[Nt].$implicit}attach(e,t){let i=t[_r];this.needsIndexUpdate||=e!==this.length,Vf(this.lContainer,t,e,yc(this.templateTNode,i)),AM(this.lContainer,e)}detach(e){return this.needsIndexUpdate||=e!==this.length-1,DM(this.lContainer,e),RM(this.lContainer,e)}create(e,t){let i=tf(this.lContainer,this.templateTNode.tView.ssrId);return Bf(this.hostLView,this.templateTNode,new hf(this.lContainer,t,e),{dehydratedView:i})}destroy(e){Ic(e[Ie],e)}updateValue(e,t){this.getLView(e)[Nt].$implicit=t}reset(){this.needsIndexUpdate=!1}updateIndexes(){if(this.needsIndexUpdate)for(let e=0;e<this.length;e++)this.getLView(e)[Nt].$index=e}getLView(e){return NM(this.lContainer,e)}};function wi(n){let e=Ce(null),t=_i();try{let i=ot(),r=i[Ie],o=i[t],s=t+1,a=xv(i,s);if(o.liveCollection===void 0){let l=Ev(r,s);o.liveCollection=new mf(a,i,l)}else o.liveCollection.reset();let c=o.liveCollection;if(IM(c,n,o.trackByFn,e),c.updateIndexes(),o.hasEmptyBlock){let l=Is(),u=c.length===0;if(Ao(i,l,u)){let f=t+2,h=xv(i,f);if(u){let p=Ev(r,f),v=Rb(h,p,i),E=Bf(i,p,void 0,{dehydratedView:v});Vf(h,E,0,yc(p,v))}else r.firstUpdatePass&&Cb(h),Eb(h,0)}}}finally{Ce(e)}}function xv(n,e){return n[e]}function AM(n,e){if(n.length<=Ct)return;let t=Ct+e,i=n[t];i&&IS(i)}function DM(n,e){if(n.length<=Ct)return;let t=Ct+e,i=n[t];i&&CS(i)}function RM(n,e){return Fs(n,e)}function NM(n,e){return xb(n,e)}function Ev(n,e){return $a(n,e)}function oe(n,e,t){let i=ot(),r=Is();if(Ao(i,r,e)){let o=bn(),s=Pd();KS(s,i,n,e,i[Mt],t)}return oe}function gf(n,e,t,i,r){Ff(e,n,t,r?"class":"style",i)}function b(n,e,t,i){let r=ot(),o=r[Ie],s=n+en,a=o.firstCreatePass?By(s,r,2,e,tb,Sg(),t,i):o.data[s];if(Gi(a)){let c=r[Vn].tracingService;if(c&&c.componentCreate){let l=o.data[a.directiveStart+a.componentOffset];return c.componentCreate(Ly(l),()=>(Sv(n,e,r,a,i),b),l.type)}}return Sv(n,e,r,a,i),b}function Sv(n,e,t,i,r){if(yy(i,t,n,e,r_),ja(i)){let o=t[Ie];$S(o,t,i),Kv(o,i,t)}r!=null&&kf(t,i)}function w(){let n=bn(),e=Pn(),t=_y(e);return n.firstCreatePass&&Hy(n,t),wd(t)&&Td(),Md(),t.classesWithoutHost!=null&&OE(t)&&gf(n,t,ot(),t.classesWithoutHost,!0),t.stylesWithoutHost!=null&&kE(t)&&gf(n,t,ot(),t.stylesWithoutHost,!1),w}function Q(n,e,t,i){return b(n,e,t,i),w(),Q}function Ae(n,e,t,i){let r=ot(),o=r[Ie],s=n+en,a=o.firstCreatePass?jb(s,o,2,e,t,i):o.data[s];return yy(a,r,n,e,r_),i!=null&&kf(r,a),Ae}function De(){let n=Pn(),e=_y(n);return wd(e)&&Td(),Md(),De}function Be(n,e,t,i){return Ae(n,e,t,i),De(),Be}var r_=(n,e,t,i,r)=>(nc(!0),ty(e[Mt],i,Ld()));function Do(){return ot()}function qt(n,e,t){let i=ot(),r=bn(),o=Pn();return PM(r,i,i[Mt],o,n,e,t),qt}function Ro(n,e,t){let i=ot(),r=bn(),o=Pn();return(o.type&3||t)&&Oy(o,r,i,t,i[Mt],n,e,fc(o,i,e)),Ro}function PM(n,e,t,i,r,o,s){let a=!0,c=null;if((i.type&3||s)&&(c??=fc(i,e,o),Oy(i,n,e,s,t,r,o,c)&&(a=!1)),a){let l=i.outputs?.[r],u=i.hostDirectiveOutputs?.[r];if(u&&u.length)for(let f=0;f<u.length;f+=2){let h=u[f],p=u[f+1];c??=fc(i,e,o),uv(i,e,h,p,r,c)}if(l&&l.length)for(let f of l)c??=fc(i,e,o),uv(i,e,f,r,r,c)}}function Ti(n=1){return Lg(n)}function Oc(n,e,t){return $y(n,e,t),Oc}function Zf(n){let e=ot(),t=bn(),i=Ka();As(i+1);let r=$f(t,i);if(n.dirty&&mg(e)===((r.metadata.flags&2)===2)){if(r.matches===null)n.reset([]);else{let o=qy(e,i);n.reset(o,Bv),n.notifyOnChanges()}return!0}return!1}function Kf(){return Wf(ot(),Ka())}function kc(n,e,t,i){return gM(n,$y(e,t,i)),kc}function Jf(n=1){As(Ka()+n)}function ac(n,e){return n<<17|e<<2}function Dr(n){return n>>17&32767}function LM(n){return(n&2)==2}function OM(n,e){return n&131071|e<<17}function vf(n){return n|2}function To(n){return(n&131068)>>2}function Wd(n,e){return n&-131069|e<<2}function kM(n){return(n&1)===1}function yf(n){return n|1}function FM(n,e,t,i,r,o){let s=o?e.classBindings:e.styleBindings,a=Dr(s),c=To(s);n[i]=t;let l=!1,u;if(Array.isArray(t)){let f=t;u=f[1],(u===null||ho(f,u)>0)&&(l=!0)}else u=t;if(r)if(c!==0){let h=Dr(n[a+1]);n[i+1]=ac(h,a),h!==0&&(n[h+1]=Wd(n[h+1],i)),n[a+1]=OM(n[a+1],i)}else n[i+1]=ac(a,0),a!==0&&(n[a+1]=Wd(n[a+1],i)),a=i;else n[i+1]=ac(c,0),a===0?a=i:n[c+1]=Wd(n[c+1],i),c=i;l&&(n[i+1]=vf(n[i+1])),bv(n,u,i,!0),bv(n,u,i,!1),UM(e,u,n,i,o),s=ac(a,c),o?e.classBindings=s:e.styleBindings=s}function UM(n,e,t,i,r){let o=r?n.residualClasses:n.residualStyles;o!=null&&typeof e=="string"&&ho(o,e)>=0&&(t[i+1]=yf(t[i+1]))}function bv(n,e,t,i){let r=n[t+1],o=e===null,s=i?Dr(r):To(r),a=!1;for(;s!==0&&(a===!1||o);){let c=n[s],l=n[s+1];BM(c,e)&&(a=!0,n[s+1]=i?yf(l):vf(l)),s=i?Dr(l):To(l)}a&&(n[t+1]=i?vf(r):yf(r))}function BM(n,e){return n===null||e==null||(Array.isArray(n)?n[1]:n)===e?!0:Array.isArray(n)&&typeof e=="string"?ho(n,e)>=0:!1}var Gn={textEnd:0,key:0,keyEnd:0,value:0,valueEnd:0};function HM(n){return n.substring(Gn.key,Gn.keyEnd)}function VM(n){return zM(n),o_(n,s_(n,0,Gn.textEnd))}function o_(n,e){let t=Gn.textEnd;return t===e?-1:(e=Gn.keyEnd=GM(n,Gn.key=e,t),s_(n,e,t))}function zM(n){Gn.key=0,Gn.keyEnd=0,Gn.value=0,Gn.valueEnd=0,Gn.textEnd=n.length}function s_(n,e,t){for(;e<t&&n.charCodeAt(e)<=32;)e++;return e}function GM(n,e,t){for(;e<t&&n.charCodeAt(e)>32;)e++;return e}function No(n,e,t){return a_(n,e,t,!1),No}function Pt(n,e){return a_(n,e,null,!0),Pt}function Qf(n){WM(KM,jM,n,!0)}function jM(n,e){for(let t=VM(e);t>=0;t=o_(e,t))Ua(n,HM(e),!0)}function a_(n,e,t,i){let r=ot(),o=bn(),s=Dd(2);if(o.firstUpdatePass&&l_(o,n,s,i),e!==si&&Ao(r,s,e)){let a=o.data[_i()];u_(o,a,r,r[Mt],n,r[s+1]=QM(e,t),i,s)}}function WM(n,e,t,i){let r=bn(),o=Dd(2);r.firstUpdatePass&&l_(r,null,o,i);let s=ot();if(t!==si&&Ao(s,o,t)){let a=r.data[_i()];if(d_(a,i)&&!c_(r,o)){let c=i?a.classesWithoutHost:a.stylesWithoutHost;c!==null&&(t=Da(c,t||"")),gf(r,a,s,t,i)}else JM(r,a,s,s[Mt],s[o+1],s[o+1]=ZM(n,e,t),i,o)}}function c_(n,e){return e>=n.expandoStartIndex}function l_(n,e,t,i){let r=n.data;if(r[t+1]===null){let o=r[_i()],s=c_(n,t);d_(o,i)&&e===null&&!s&&(e=!1),e=$M(r,o,e,i),FM(r,o,e,t,s,i)}}function $M(n,e,t,i){let r=Dg(n),o=i?e.residualClasses:e.residualStyles;if(r===null)(i?e.classBindings:e.styleBindings)===0&&(t=$d(null,n,e,t,i),t=Vs(t,e.attrs,i),o=null);else{let s=e.directiveStylingLast;if(s===-1||n[s]!==r)if(t=$d(r,n,e,t,i),o===null){let c=qM(n,e,i);c!==void 0&&Array.isArray(c)&&(c=$d(null,n,e,c[1],i),c=Vs(c,e.attrs,i),XM(n,e,i,c))}else o=YM(n,e,i)}return o!==void 0&&(i?e.residualClasses=o:e.residualStyles=o),t}function qM(n,e,t){let i=t?e.classBindings:e.styleBindings;if(To(i)!==0)return n[Dr(i)]}function XM(n,e,t,i){let r=t?e.classBindings:e.styleBindings;n[Dr(r)]=i}function YM(n,e,t){let i,r=e.directiveEnd;for(let o=1+e.directiveStylingLast;o<r;o++){let s=n[o].hostAttrs;i=Vs(i,s,t)}return Vs(i,e.attrs,t)}function $d(n,e,t,i,r){let o=null,s=t.directiveEnd,a=t.directiveStylingLast;for(a===-1?a=t.directiveStart:a++;a<s&&(o=e[a],i=Vs(i,o.hostAttrs,r),o!==n);)a++;return n!==null&&(t.directiveStylingLast=a),i}function Vs(n,e,t){let i=t?1:2,r=-1;if(e!==null)for(let o=0;o<e.length;o++){let s=e[o];typeof s=="number"?r=s:r===i&&(Array.isArray(n)||(n=n===void 0?[]:["",n]),Ua(n,s,t?!0:e[++o]))}return n===void 0?null:n}function ZM(n,e,t){if(t==null||t==="")return Un;let i=[],r=Mo(t);if(Array.isArray(r))for(let o=0;o<r.length;o++)n(i,r[o],!0);else if(r instanceof Set)for(let o of r)n(i,o,!0);else if(typeof r=="object")for(let o in r)Object.hasOwn(r,o)&&n(i,o,r[o]);else typeof r=="string"&&e(i,r);return i}function KM(n,e,t){let i=String(e);i!==""&&!i.includes(" ")&&Ua(n,i,t)}function JM(n,e,t,i,r,o,s,a){r===si&&(r=Un);let c=0,l=0,u=0<r.length?r[0]:null,f=0<o.length?o[0]:null;for(;u!==null||f!==null;){let h=c<r.length?r[c+1]:void 0,p=l<o.length?o[l+1]:void 0,v=null,E;u===f?(c+=2,l+=2,h!==p&&(v=f,E=p)):f===null||u!==null&&u<f?(c+=2,v=u):(l+=2,v=f,E=p),v!==null&&u_(n,e,t,i,v,E,s,a),u=c<r.length?r[c]:null,f=l<o.length?o[l]:null}}function u_(n,e,t,i,r,o,s,a){if(!(e.type&3))return;let c=n.data,l=c[a+1],u=kM(l)?Mv(c,e,t,r,To(l),s):void 0;if(!Mc(u)){Mc(o)||LM(l)&&(o=Mv(c,null,t,r,a,s));let f=_d(_i(),t);zS(i,s,f,r,o)}}function Mv(n,e,t,i,r,o){let s=e===null,a;for(;r>0;){let c=n[r],l=Array.isArray(c),u=l?c[1]:c,f=u===null,h=t[r+1];h===si&&(h=f?Un:void 0);let p=f?Ba(h,i):u===i?h:void 0;if(l&&!Mc(p)&&(p=Ba(c,i)),Mc(p)&&(a=p,s))return a;let v=n[r+1];r=s?Dr(v):To(v)}if(e!==null){let c=o?e.residualClasses:e.residualStyles;c!=null&&(a=Ba(c,i))}return a}function Mc(n){return n!==void 0}function QM(n,e){return n==null||n===""||(typeof e=="string"?n=Mo(n)+e:typeof n=="object"&&(n=Aa(Mo(n)))),n}function d_(n,e){return(n.flags&(e?8:16))!==0}function d(n,e=""){let t=ot(),i=bn(),r=n+en,o=i.firstCreatePass?Rc(i,r,1,e,null):i.data[r],s=ew(i,t,o,e);t[r]=s,tc()&&Rf(i,t,s,o),_o(o,!1)}var ew=(n,e,t,i)=>(nc(!0),cS(e[Mt],i));function tw(n,e,t,i=""){return Ao(n,Is(),t)?e+Oa(t)+i:si}function Wt(n){return zs("",n),Wt}function zs(n,e,t){let i=ot(),r=tw(i,n,e,t);return r!==si&&nw(i,_i(),r),zs}function nw(n,e,t){let i=_d(e,n);lS(n[Mt],i,t)}var f_=(()=>{class n{applicationErrorHandler=ce(Cr);appRef=ce(Pc);taskService=ce(xo);ngZone=ce(En);zonelessEnabled=ce(Ns);tracing=ce(Io,{optional:!0});zoneIsDefined=typeof Zone<"u"&&!!Zone.root.run;schedulerTickApplyArgs=[{data:{__scheduler_tick__:!0}}];subscriptions=new Jt;innerNgZone=this.zoneIsDefined?this.ngZone._inner??null:null;scheduleInRootZone=!this.zonelessEnabled&&this.zoneIsDefined&&(ce(Ud,{optional:!0})??!1);cancelScheduledCallback=null;useMicrotaskScheduler=!1;runningTick=!1;pendingRenderTaskId=null;constructor(){this.subscriptions.add(this.appRef.afterTick.subscribe(()=>{let t=this.taskService.add();if(!this.runningTick&&(this.cleanup(),!this.zonelessEnabled||this.appRef.includeAllTestViews)){this.taskService.remove(t);return}this.switchToMicrotaskScheduler(),this.taskService.remove(t)})),this.subscriptions.add(this.ngZone.onUnstable.subscribe(()=>{this.runningTick||this.cleanup()}))}switchToMicrotaskScheduler(){this.ngZone.runOutsideAngular(()=>{let t=this.taskService.add();this.useMicrotaskScheduler=!0,queueMicrotask(()=>{this.useMicrotaskScheduler=!1,this.taskService.remove(t)})})}notify(t){if(!this.zonelessEnabled&&t===5)return;switch(t){case 0:case 2:{this.appRef.dirtyFlags|=2;break}case 3:case 4:case 5:case 1:{this.appRef.dirtyFlags|=4;break}case 6:{this.appRef.dirtyFlags|=2;break}case 12:{this.appRef.dirtyFlags|=16;break}case 13:{this.appRef.dirtyFlags|=2;break}case 11:break;default:this.appRef.dirtyFlags|=8}if(this.appRef.dirtyFlags!==0&&!this.appRef.destroyed&&(this.appRef.tracingSnapshot=this.tracing?.snapshot(this.appRef.tracingSnapshot)??null),!this.shouldScheduleTick())return;let i=this.useMicrotaskScheduler?Bg:Od;this.pendingRenderTaskId=this.taskService.add(),this.scheduleInRootZone?this.cancelScheduledCallback=Zone.root.run(()=>i(()=>this.tick())):this.cancelScheduledCallback=this.ngZone.runOutsideAngular(()=>i(()=>this.tick()))}shouldScheduleTick(){return!(this.appRef.destroyed||this.pendingRenderTaskId!==null||this.runningTick||this.appRef._runningTick||!this.zonelessEnabled&&this.innerNgZone!==null&&this.isInNgZone())}isInNgZone(){let t=Zone.current;for(;t;){if(t===this.innerNgZone)return!0;t=t.parent}return!1}tick(){if(this.runningTick||this.appRef.destroyed)return;if(this.appRef.dirtyFlags===0){this.appRef.tracingSnapshot?.dispose(),this.appRef.tracingSnapshot=null,this.cleanup();return}!this.zonelessEnabled&&this.appRef.dirtyFlags&7&&(this.appRef.dirtyFlags|=1);let t=this.taskService.add();try{this.ngZone.run(()=>{this.runningTick=!0,this.appRef._tick()},void 0,this.schedulerTickApplyArgs)}catch(i){this.applicationErrorHandler(i)}finally{this.taskService.remove(t),this.cleanup()}}ngOnDestroy(){this.subscriptions.unsubscribe(),this.cleanup()}cleanup(){if(this.runningTick=!1,this.cancelScheduledCallback?.(),this.cancelScheduledCallback=null,this.pendingRenderTaskId!==null){let t=this.pendingRenderTaskId;this.pendingRenderTaskId=null,this.taskService.remove(t)}}static \u0275fac=function(i){return new(i||n)};static \u0275prov=Tc({token:n,factory:n.\u0275fac})}return n})();function h_(){return[{provide:gr,useExisting:f_},{provide:En,useClass:ys},{provide:Ns,useValue:!0}]}function Ft(n,e){return fs(n,e?.equal)}function v_(n,e){let t=Object.create(Cv);t.value=n,t.transformFn=e?.transform;function i(){if(to(t),t.value===_f){let r=null;throw new je(-950,r)}return t.value}return i[Kt]=t,i}function p_(n,e){return v_(n,e)}function uw(n){return v_(_f,n)}var Bc=(p_.required=uw,p_);function m_(n,e){return Yy(e)}function dw(n,e){return Zy(e)}var y_=(m_.required=dw,m_);var fw=1e4;var NB=fw-1e3;var eh=new Je(""),hw=new Je("");function Fc(n){return!n.moduleRef}function pw(n){let e=Fc(n)?n.r3Injector:n.moduleRef.injector,t=e.get(En);return t.run(()=>{Fc(n)?n.r3Injector.resolveInjectorInitializers():n.moduleRef.resolveInjectorInitializers();let i=e.get(Cr),r;if(t.runOutsideAngular(()=>{r=t.onError.subscribe({next:i})}),Fc(n)){let s=()=>e.destroy(),a=n.platformInjector.get(eh);a.add(s),e.onDestroy(()=>{r.unsubscribe(),a.delete(s)})}else{let s=()=>n.moduleRef.destroy(),a=n.platformInjector.get(eh);a.add(s),n.moduleRef.onDestroy(()=>{Ls(n.allPlatformModules,n.moduleRef),r.unsubscribe(),a.delete(s)})}let o=(s,a)=>{if(!e.destroyed){if(!e.get(hw,!0)){a?.();return}s()}};return gw(i,t,e,()=>{let s=e.get(xo),a=s.add(),c=e.get(Xf);if(Fc(n)){let l=e.get(Pc);return c.runInitializers(),c.donePromise.then(()=>(o(()=>{n.rootComponent!==void 0&&l.bootstrap(n.rootComponent)}),l)).finally(()=>{s.remove(a)})}return c.runInitializers(),c.donePromise.then(()=>(o(()=>mw?.(n.moduleRef,n.allPlatformModules),()=>n.allPlatformModules.push(n.moduleRef)),n.moduleRef)).finally(()=>{s.remove(a)})})})}var mw;function gw(n,e,t,i){try{let r=i();return qf(r)?r.catch(o=>{throw t.destroyed||e.runOutsideAngular(()=>n(o)),o}):r}catch(r){throw t.destroyed||e.runOutsideAngular(()=>n(r)),r}}var Uc=null;function vw(n=[],e){return ti.create({name:e,providers:[{provide:Es,useValue:"platform"},{provide:eh,useValue:new Set([()=>Uc=null])},...n]})}function yw(n=[]){if(Uc)return Uc;let e=vw(n);return Uc=e,i_(),_w(e),e}function _w(n){let e=n.get(ic,null);Va(n,()=>{e?.forEach(t=>t())})}function __(n){let{rootComponent:e,appProviders:t,platformProviders:i,platformRef:r}=n;vt(st.BootstrapApplicationStart);try{let o=r?.injector??yw(i),s=[h_(),Gg,...t||[]],a=new Hs({providers:s,parent:o,debugName:"",runEnvironmentInitializers:!1});if(r?.destroyed){let c=a.injector.get(Pc);return a.injector.destroy(),Promise.resolve(c)}return pw({r3Injector:a.injector,platformInjector:o,rootComponent:e})}catch(o){return Promise.reject(o)}finally{vt(st.BootstrapApplicationEnd)}}var x_=null;function js(){return x_}function th(n){x_??=n}var Gs=class{};function nh(n,e){e=encodeURIComponent(e);for(let t of n.split(";")){let i=t.indexOf("="),[r,o]=i==-1?[t,""]:[t.slice(0,i),t.slice(i+1)];if(r.trim()!==e)continue;let s=o;try{s=decodeURIComponent(o)}catch{}return s.length>1&&s[0]==='"'&&s[s.length-1]==='"'&&(s=s.slice(1,-1)),s}return null}var E_="browser";var Ws=class{_doc;constructor(e){this._doc=e}manager},Hc=(()=>{class n extends Ws{constructor(t){super(t)}supports(t){return!0}addEventListener(t,i,r,o){return t.addEventListener(i,r,o),()=>this.removeEventListener(t,i,r,o)}removeEventListener(t,i,r,o){return t.removeEventListener(i,r,o)}static \u0275fac=function(i){return new(i||n)(ft(ht))};static \u0275prov=gt({token:n,factory:n.\u0275fac})}return n})(),Gc=new Je(""),sh=(()=>{class n{_zone;_plugins;_eventNameToPlugin=new Map;constructor(t,i){this._zone=i,t.forEach(s=>{s.manager=this});let r=t.filter(s=>!(s instanceof Hc));this._plugins=r.slice().reverse();let o=t.find(s=>s instanceof Hc);o&&this._plugins.push(o)}addEventListener(t,i,r,o){return this._findPluginFor(i).addEventListener(t,i,r,o)}getZone(){return this._zone}_findPluginFor(t){let i=this._eventNameToPlugin.get(t);if(i)return i;if(i=this._plugins.find(o=>o.supports(t)),!i)throw new je(-5101,!1);return this._eventNameToPlugin.set(t,i),i}static \u0275fac=function(i){return new(i||n)(ft(Gc),ft(En))};static \u0275prov=gt({token:n,factory:n.\u0275fac})}return n})(),ih="ng-app-id";function S_(n){for(let e of n)e.remove()}function b_(n,e){let t=e.createElement("style");return t.textContent=n,t}function xw(n,e,t,i){let r=n.head?.querySelectorAll(`style[${ih}="${e}"],link[${ih}="${e}"]`);if(!r||r.length===0)return!1;for(let o of r)o.removeAttribute(ih),o instanceof HTMLLinkElement?i.set(o.href.slice(o.href.lastIndexOf("/")+1),{usage:0,elements:[o]}):o.textContent&&t.set(o.textContent,{usage:0,elements:[o]});return!0}function oh(n,e){let t=e.createElement("link");return t.setAttribute("rel","stylesheet"),t.setAttribute("href",n),t}var ah=(()=>{class n{doc;appId;nonce;inline=new Map;external=new Map;hosts=new Set;constructor(t,i,r,o={}){this.doc=t,this.appId=i,this.nonce=r,xw(t,i,this.inline,this.external)&&this.hosts.add(t.head)}addStyles(t,i){for(let r of t)this.addUsage(r,this.inline,b_);i?.forEach(r=>this.addUsage(r,this.external,oh))}removeStyles(t,i){for(let r of t)this.removeUsage(r,this.inline);i?.forEach(r=>this.removeUsage(r,this.external))}addUsage(t,i,r){let o=i.get(t);o?o.usage++:i.set(t,{usage:1,elements:[...this.hosts].map(s=>this.addElement(s,r(t,this.doc)))})}removeUsage(t,i){let r=i.get(t);r&&(r.usage--,r.usage<=0&&(S_(r.elements),i.delete(t)))}ngOnDestroy(){for(let[,{elements:t}]of[...this.inline,...this.external])S_(t);this.hosts.clear()}addHost(t){if(!this.hosts.has(t)){this.hosts.add(t);for(let[i,{elements:r}]of this.inline)r.push(this.addElement(t,b_(i,this.doc)));for(let[i,{elements:r}]of this.external)r.push(this.addElement(t,oh(i,this.doc)))}}removeHost(t){this.hosts.delete(t);for(let i of[...this.inline.values(),...this.external.values()]){let r=[];for(let o of i.elements)o.parentNode===t?o.remove():r.push(o);i.elements=r}}addElement(t,i){return this.nonce&&i.setAttribute("nonce",this.nonce),t.appendChild(i)}static \u0275fac=function(i){return new(i||n)(ft(ht),ft(Ds),ft(rc,8),ft(Rs))};static \u0275prov=gt({token:n,factory:n.\u0275fac})}return n})(),rh={svg:"http://www.w3.org/2000/svg",xhtml:"http://www.w3.org/1999/xhtml",xlink:"http://www.w3.org/1999/xlink",xml:"http://www.w3.org/XML/1998/namespace",xmlns:"http://www.w3.org/2000/xmlns/",math:"http://www.w3.org/1998/Math/MathML"},ch=/%COMP%/g;var w_="%COMP%",Ew=`_nghost-${w_}`,Sw=`_ngcontent-${w_}`,bw=!0,Mw=new Je("",{factory:()=>bw}),ww=new Je("");function Tw(n){return Sw.replace(ch,n)}function Cw(n){return Ew.replace(ch,n)}function T_(n,e){return e.map(t=>t.replace(ch,n))}var lh=(()=>{class n{eventManager;sharedStylesHost;appId;removeStylesOnCompDestroy;doc;ngZone;nonce;tracingService;rendererByCompId=new Map;defaultRenderer;cssVarNamespace;constructor(t,i,r,o,s,a,c=null,l=null,u=null){this.eventManager=t,this.sharedStylesHost=i,this.appId=r,this.removeStylesOnCompDestroy=o,this.doc=s,this.ngZone=a,this.nonce=c,this.tracingService=l,this.cssVarNamespace=u??"",this.defaultRenderer=new $s(t,s,a,this.tracingService,this.cssVarNamespace)}createRenderer(t,i){if(!t||!i)return this.defaultRenderer;let r=this.getOrCreateRenderer(t,i);return r instanceof zc?r.applyToHost(t):r instanceof qs&&r.applyStyles(),r}getOrCreateRenderer(t,i){let r=this.rendererByCompId,o=r.get(i.id);if(!o){let s=this.doc,a=this.ngZone,c=this.eventManager,l=this.sharedStylesHost,u=this.removeStylesOnCompDestroy,f=this.tracingService;switch(i.encapsulation){case jn.Emulated:o=new zc(c,l,i,this.appId,u,s,a,f,this.cssVarNamespace);break;case jn.ShadowDom:return new Vc(c,t,i,s,a,this.nonce,f,this.cssVarNamespace,l);case jn.ExperimentalIsolatedShadowDom:return new Vc(c,t,i,s,a,this.nonce,f,this.cssVarNamespace);default:o=new qs(c,l,i,u,s,a,f,this.cssVarNamespace);break}r.set(i.id,o)}return o}ngOnDestroy(){this.rendererByCompId.clear()}componentReplaced(t){this.rendererByCompId.delete(t)}static \u0275fac=function(i){return new(i||n)(ft(sh),ft(Rr),ft(Ds),ft(Mw),ft(ht),ft(En),ft(rc),ft(Io,8),ft(ww,8))};static \u0275prov=gt({token:n,factory:n.\u0275fac})}return n})(),$s=class{eventManager;doc;ngZone;tracingService;cssVarNamespace;data=Object.create(null);throwOnSyntheticProps=!0;constructor(e,t,i,r,o=""){this.eventManager=e,this.doc=t,this.ngZone=i,this.tracingService=r,this.cssVarNamespace=o}destroy(){}destroyNode=null;createElement(e,t){return t?this.doc.createElementNS(rh[t]||t,e):this.doc.createElement(e)}createComment(e){return this.doc.createComment(e)}createText(e){return this.doc.createTextNode(e)}appendChild(e,t){(M_(e)?e.content:e).appendChild(t)}insertBefore(e,t,i){if(e){let r=M_(e)?e.content:e;try{r.insertBefore(t,i)}catch(o){throw i!=null&&i.parentNode!==r?new je(-5106,!1):o}}}removeChild(e,t){t.remove()}selectRootElement(e,t){let i=typeof e=="string"?this.doc.querySelector(e):e;if(!i)throw new je(-5104,!1);return t||(i.textContent=""),i}parentNode(e){return e.parentNode}nextSibling(e){return e.nextSibling}setAttribute(e,t,i,r){if(r){t=r+":"+t;let o=rh[r];o?e.setAttributeNS(o,t,i):e.setAttribute(t,i)}else e.setAttribute(t,i)}removeAttribute(e,t,i){if(i){let r=rh[i];r?e.removeAttributeNS(r,t):e.removeAttribute(`${i}:${t}`)}else e.removeAttribute(t)}addClass(e,t){e.classList.add(t)}removeClass(e,t){e.classList.remove(t)}setStyle(e,t,i,r){let o=t.startsWith("--");o&&(t=t.replace("%NS%",this.cssVarNamespace)),o||r&(Si.DashCase|Si.Important)?e.style.setProperty(t,i,r&Si.Important?"important":""):e.style[t]=i}removeStyle(e,t,i){let r=t.startsWith("--");r&&(t=t.replace("%NS%",this.cssVarNamespace)),r||i&Si.DashCase?e.style.removeProperty(t):e.style[t]=""}setProperty(e,t,i){e!=null&&(e[t]=i)}setValue(e,t){e.nodeValue=t}listen(e,t,i,r){if(typeof e=="string"&&(e=js().getGlobalEventTarget(this.doc,e),!e))throw new je(-5102,!1);let o=this.decoratePreventDefault(i);return this.tracingService?.wrapEventListener&&(o=this.tracingService.wrapEventListener(e,t,o)),this.eventManager.addEventListener(e,t,o,r)}decoratePreventDefault(e){return t=>{if(t==="__ngUnwrap__")return e;e(t)===!1&&t.preventDefault()}}};function M_(n){return n.tagName==="TEMPLATE"&&n.content!==void 0}var Vc=class extends $s{hostEl;sharedStylesHost;shadowRoot;constructor(e,t,i,r,o,s,a,c,l){super(e,r,o,a,c),this.hostEl=t,this.sharedStylesHost=l,this.shadowRoot=t.attachShadow({mode:"open"}),this.sharedStylesHost&&this.sharedStylesHost.addHost(this.shadowRoot);let u=i.styles;u=T_(i.id,u).map(h=>h.replace(/%NS%/g,c));for(let h of u){let p=document.createElement("style");s&&p.setAttribute("nonce",s),p.textContent=h,this.shadowRoot.appendChild(p)}let f=i.getExternalStyles?.();if(f)for(let h of f){let p=oh(h,r);s&&p.setAttribute("nonce",s),this.shadowRoot.appendChild(p)}}nodeOrShadowRoot(e){return e===this.hostEl?this.shadowRoot:e}appendChild(e,t){return super.appendChild(this.nodeOrShadowRoot(e),t)}insertBefore(e,t,i){return super.insertBefore(this.nodeOrShadowRoot(e),t,i)}removeChild(e,t){return super.removeChild(null,t)}parentNode(e){return this.nodeOrShadowRoot(super.parentNode(this.nodeOrShadowRoot(e)))}destroy(){this.sharedStylesHost&&this.sharedStylesHost.removeHost(this.shadowRoot)}},qs=class extends $s{sharedStylesHost;removeStylesOnCompDestroy;styles;styleUrls;constructor(e,t,i,r,o,s,a,c,l){super(e,o,s,a,c),this.sharedStylesHost=t,this.removeStylesOnCompDestroy=r;let u=i.styles,f=l?T_(l,u):u;this.styles=f.map(h=>h.replace(/%NS%/g,c)),this.styleUrls=i.getExternalStyles?.(l)}applyStyles(){this.sharedStylesHost.addStyles(this.styles,this.styleUrls)}destroy(){this.removeStylesOnCompDestroy&&Cf.size===0&&this.sharedStylesHost.removeStyles(this.styles,this.styleUrls)}},zc=class extends qs{contentAttr;hostAttr;constructor(e,t,i,r,o,s,a,c,l){let u=r+"-"+i.id;super(e,t,i,o,s,a,c,l,u),this.contentAttr=Tw(u),this.hostAttr=Cw(u)}applyToHost(e){this.applyStyles(),this.setAttribute(e,this.hostAttr,"")}createElement(e,t){let i=super.createElement(e,t);return super.setAttribute(i,this.contentAttr,""),i}};var jc=class n extends Gs{supportsDOMEvents=!0;static makeCurrent(){th(new n)}onAndCancel(e,t,i,r){return e.addEventListener(t,i,r),()=>{e.removeEventListener(t,i,r)}}dispatchEvent(e,t){e.dispatchEvent(t)}remove(e){e.remove()}createElement(e,t){return t=t||this.getDefaultDocument(),t.createElement(e)}createHtmlDocument(){return document.implementation.createHTMLDocument("fakeTitle")}getDefaultDocument(){return document}isElementNode(e){return e.nodeType===Node.ELEMENT_NODE}isShadowRoot(e){return e instanceof DocumentFragment}getGlobalEventTarget(e,t){return t==="window"?window:t==="document"?e:t==="body"?e.body:null}getBaseHref(e){let t=Iw();return t==null?null:Aw(t)}resetBaseElement(){Xs=null}getUserAgent(){return window.navigator.userAgent}getCookie(e){return nh(document.cookie,e)}},Xs=null;function Iw(){return Xs=Xs||document.head.querySelector("base"),Xs?Xs.getAttribute("href"):null}function Aw(n){return new URL(n,document.baseURI).pathname}var C_=["alt","control","meta","shift"],Dw={"\b":"Backspace","	":"Tab","\x7F":"Delete","\x1B":"Escape",Del:"Delete",Esc:"Escape",Left:"ArrowLeft",Right:"ArrowRight",Up:"ArrowUp",Down:"ArrowDown",Menu:"ContextMenu",Scroll:"ScrollLock",Win:"OS"},Rw={alt:n=>n.altKey,control:n=>n.ctrlKey,meta:n=>n.metaKey,shift:n=>n.shiftKey},I_=(()=>{class n extends Ws{constructor(t){super(t)}supports(t){return n.parseEventName(t)!=null}addEventListener(t,i,r,o){let s=n.parseEventName(i),a=n.eventCallback(s.fullKey,r,this.manager.getZone());return this.manager.getZone().runOutsideAngular(()=>js().onAndCancel(t,s.domEventName,a,o))}static parseEventName(t){let i=t.toLowerCase().split("."),r=i.shift();if(i.length===0||!(r==="keydown"||r==="keyup"))return null;let o=n._normalizeKey(i.pop()),s="",a=i.indexOf("code");if(a>-1&&(i.splice(a,1),s="code."),C_.forEach(l=>{let u=i.indexOf(l);u>-1&&(i.splice(u,1),s+=l+".")}),s+=o,i.length!=0||o.length===0)return null;let c={};return c.domEventName=r,c.fullKey=s,c}static matchEventFullKeyCode(t,i){let r=Dw[t.key]||t.key,o="";return i.indexOf("code.")>-1&&(r=t.code,o="code."),r==null||!r?!1:(r=r.toLowerCase(),r===" "?r="space":r==="."&&(r="dot"),C_.forEach(s=>{if(s!==r){let a=Rw[s];a(t)&&(o+=s+".")}}),o+=r,o===i)}static eventCallback(t,i,r){return o=>{n.matchEventFullKeyCode(o,t)&&r.runGuarded(()=>i(o))}}static _normalizeKey(t){return t==="esc"?"escape":t}static \u0275fac=function(i){return new(i||n)(ft(ht))};static \u0275prov=gt({token:n,factory:n.\u0275fac})}return n})();async function uh(n,e,t){let i=Ot({rootComponent:n},Nw(e,t));return __(i)}function Nw(n,e){return{platformRef:e?.platformRef,appProviders:[...Fw,...n?.providers??[]],platformProviders:kw}}function Pw(){jc.makeCurrent()}function Lw(){return new vi}function Ow(){return bf(document),document}var kw=[{provide:Rs,useValue:E_},{provide:ic,useValue:Pw,multi:!0},{provide:ht,useFactory:Ow}];var Fw=[{provide:Es,useValue:"root"},{provide:vi,useFactory:Lw},{provide:Gc,useClass:Hc,multi:!0},{provide:Gc,useClass:I_,multi:!0},lh,{provide:Rr,useClass:ah},{provide:ah,useExisting:Rr},sh,{provide:Ar,useExisting:lh},[]];var A_={providers:[Fd()]};var D_=.03,Uw=2e-4,Bw=.11,Po=class n{document=ce(ht);context=null;clickListenerAttached=!1;play(){let e=this.ensureContext();if(!e)return;let t=e.currentTime,i=Math.max(1,Math.ceil(e.sampleRate*D_)),r=e.createBuffer(1,i,e.sampleRate),o=r.getChannelData(0),s=Math.max(1,Math.floor(e.sampleRate*Uw));for(let f=0;f<i;f+=1){let h=Math.min(1,f/s);o[f]=(Math.random()*2-1)*h}let a=e.createBufferSource();a.buffer=r;let c=e.createBiquadFilter();c.type="highpass",c.frequency.setValueAtTime(1900,t);let l=e.createBiquadFilter();l.type="lowpass",l.frequency.setValueAtTime(15e3,t);let u=e.createGain();u.gain.setValueAtTime(Bw,t),u.gain.exponentialRampToValueAtTime(1e-4,t+.011),a.connect(c),c.connect(l),l.connect(u),u.connect(e.destination),a.start(t),a.stop(t+D_)}listenForClicks(){this.clickListenerAttached||(this.clickListenerAttached=!0,this.document.addEventListener("click",this.onDocumentClick,{capture:!0}))}ngOnDestroy(){this.document.removeEventListener("click",this.onDocumentClick,{capture:!0}),this.context?.close(),this.context=null}onDocumentClick=e=>{if(!e.isTrusted)return;let t=e.target;t instanceof Element&&t.closest(Hw)&&this.play()};ensureContext(){let e=window.AudioContext??window.webkitAudioContext;if(!e)return null;if(!this.context)try{this.context=new e}catch{return null}return this.context.state==="suspended"&&this.context.resume(),this.context}static \u0275fac=function(t){return new(t||n)};static \u0275prov=gt({token:n,factory:n.\u0275fac,providedIn:"root"})},Hw=["a[href]","button",'[role="button"]',".proj-card",".proj-dot",".carousel-top-btn",".service-card",".connect-row",".hero-scroll-cue",".nav-cta-btn"].join(", ");var R_=".reveal, .reveal-stagger, .reveal-anim, .reveal-left, .reveal-right",Vw={threshold:.05,rootMargin:"0px 0px -20px 0px"},Wc=class n{observer;observe(e){if(!(typeof IntersectionObserver>"u")){this.observer?.disconnect(),this.observer=new IntersectionObserver(t=>{for(let i of t)i.isIntersecting&&i.target.classList.add("in")},Vw);for(let t of e.querySelectorAll(R_))t.getBoundingClientRect().top<window.innerHeight&&t.classList.add("in"),this.observer.observe(t)}}revealAboveTheFold(e,t=0){for(let i of e.querySelectorAll(R_))i.getBoundingClientRect().top<window.innerHeight+t&&i.classList.add("in")}static \u0275fac=function(t){return new(t||n)};static \u0275prov=gt({token:n,factory:n.\u0275fac,providedIn:"root"})};var $c=class n{static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-space-background"]],decls:8,vars:0,consts:[[1,"space-bg"],[1,"space-canvas"],[1,"space-nebula"]],template:function(t,i){t&1&&(d(0,"  "),Ae(1,"div",0),d(2,`
    `),Ae(3,"div",1),d(4,`
      `),Be(5,"div",2),d(6,`
    `),De(),d(7,`
  `),De())},encapsulation:2})};var qc=class n{static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-astrolabe-deco"]],decls:22,vars:0,consts:[[1,"astrolabe-deco","astrolabe-top-left",2,"position","fixed","top","-140px","left","-140px","width","280px","height","280px","pointer-events","none","z-index","1","filter","drop-shadow(0 0 18px rgba(0, 240, 255, 0.65))","opacity","0.85"],["viewBox","0 0 200 200",2,"width","100%","height","100%","animation","ls-spin 10s linear infinite","transform-origin","center"],["cx","100","cy","100","r","95","fill","none","stroke","#00f0ff","stroke-width","2","stroke-dasharray","14 10"],["cx","100","cy","100","r","82","fill","none","stroke","#60a5fa","stroke-width","1.5","stroke-dasharray","6 8"],["d","M 100 0 L 100 200 M 0 100 L 200 100","stroke","#00f0ff","stroke-width","1.8","stroke-dasharray","6 12"],["d","M 29.3 29.3 L 170.7 170.7 M 29.3 170.7 L 170.7 29.3","stroke","rgba(96, 165, 250, 0.6)","stroke-width","1.2","stroke-dasharray","4 14"],["cx","100","cy","100","r","56","fill","none","stroke","#00f0ff","stroke-width","2","stroke-dasharray","8 6"],["cx","100","cy","100","r","30","fill","none","stroke","#60a5fa","stroke-width","1.5","stroke-dasharray","4 4"],["cx","100","cy","100","r","8","fill","#00f0ff"]],template:function(t,i){t&1&&(d(0,"  "),d(1,`
  `),Ae(2,"div",0),d(3,`
    `),ec(),Ae(4,"svg",1),d(5,`
      `),Be(6,"circle",2),d(7,`
      `),Be(8,"circle",3),d(9,`
      `),Be(10,"path",4),d(11,`
      `),Be(12,"path",5),d(13,`
      `),Be(14,"circle",6),d(15,`
      `),Be(16,"circle",7),d(17,`
      `),Be(18,"circle",8),d(19,`
    `),De(),d(20,`
  `),De(),d(21,`
`))},encapsulation:2})};var N_={en:{nav_home:"Home",nav_about:"About",nav_experience:"Experience",nav_work:"Work",nav_services:"Services",nav_contact:"Contact",lang_toggle_aria:"Select Language",theme_toggle_aria:"Toggle dark/light theme",scroll_top_aria:"Scroll to top",toast_theme_light:"Light Mode enabled \u2600\uFE0F",toast_theme_dark:"Dark Mode enabled \u{1F319}",toast_lang_switched:"Switched to English \u{1F310}",hero_motto:"DREAMS ARE NOT NEGOTIABLE",hero_explore:"EXPLORE",hero_explore_aria:"Scroll down to About",social_github:"GitHub",social_linkedin:"LinkedIn",social_resume:"Resume",social_email:"Email",about_status:"BASED IN EGYPT \u2022 OPEN FOR WORK",about_hi:"Hi, I'm",about_name:"Nancy Ahmed",about_quote:"A passionate .NET Backend Developer from Egypt, specializing in building clean, scalable APIs and high-performance database solutions. I thrive on turning complex problems into elegant, maintainable code.",about_body:"I build clean, scalable <strong>.NET</strong> backend APIs with performance-focused <strong>SQL Server</strong>, and modern tooling like <strong>Docker</strong> and <strong>GitHub</strong>.",btn_projects:"Projects",btn_contact:"Contact",stat_fresh_val:"Fresh",stat_exp:"Years Exp",stat_projects:"Projects",stat_clients:"Clients",exp_title:'Professional <span class="italic-accent">experience.</span>',exp_c1_title:"DEPI - Digital Egypt Pioneers Initiative",exp_c1_sub:"NXT Training Program",exp_c1_tag:"Training",exp_c1_desc:"Focused on practical backend projects, team workflows, and production-readiness practices within a structured professional environment.",exp_c2_title:"Freelancer Backend Developer",exp_c2_sub:".NET Core & Reverse Engineering",exp_c2_tag:"2026 - Present",exp_b1:"Built and maintained robust REST APIs with ASP.NET Core for multiple freelance clients.",exp_b2:"Designed and optimized SQL Server queries, schemas, and procedures for reliable production use.",exp_b3:"Delivered modular backend code with clean architecture patterns and versioned releases.",exp_b4:"Implemented complex business logic, strict data validation, and unified error handling.",exp_b5:"Integrated backend APIs with dynamic front-end interfaces using HTML, CSS, and JavaScript.",exp_b6:"Applied Docker concepts for containerized application environments and reliable deployment.",work_title:'Selected <span class="italic-accent">projects</span>',proj_prev_aria:"Previous project",proj_next_aria:"Next project",proj_card_details:"Details",work_banner:"Explore more builds on <strong>GitHub</strong>",services_title:'Services & <span class="italic-accent">capabilities.</span>',srv1_name:"Backend Dev",srv1_desc:"Building robust, scalable REST APIs using ASP.NET Core with clean architecture.",srv2_name:"Database",srv2_desc:"Designing optimized SQL Server schemas, stored procedures for high-performance.",srv3_name:"DevOps",srv3_desc:"Containerizing applications with Docker and managing releases via GitHub workflows.",srv4_name:"Integration",srv4_desc:"Integrating backend APIs with front-end interfaces using EF Core and modern patterns.",contact_title:`Have a project? <br /><span class="italic-accent">Let's talk.</span>`,contact_linkedin_lbl:"Professional Network",contact_github_lbl:"Code Repository",contact_connect:"Connect With Me",connect_linkedin:"Let's Connect",connect_on_linkedin:"on LinkedIn",connect_email:"Email",connect_resume:"Resume",connect_cv_dl:"Download CV",connect_copy_lbl:"Copy Email",connect_copy_val:"Click to copy",connect_copied:"Copied!",toast_email_copied:"Email copied to clipboard!",toast_email_failed:"Failed to copy email.",footer_kicker:"HAVE AN IDEA FOR A PROJECT?",footer_build:`Let's <span class="italic-accent">build.</span>`,footer_rights:"\xA9 2026 NANCY AHMED. ALL RIGHTS RESERVED.",footer_location:"EGYPT, CAIRO",modal_features_title:'<i class="fa-solid fa-circle-check"></i> Key Highlights & Features',modal_live:'Live Demo <span class="btn-arrow">\u2192</span>',modal_git:"Source Code",modal_close_aria:"Close"},ar:{nav_home:"\u0627\u0644\u0631\u0626\u064A\u0633\u064A\u0629",nav_about:"\u0639\u0646\u0651\u064A",nav_experience:"\u0627\u0644\u062E\u0628\u0631\u0627\u062A",nav_work:"\u0623\u0639\u0645\u0627\u0644\u064A",nav_services:"\u062E\u062F\u0645\u0627\u062A\u064A",nav_contact:"\u062A\u0648\u0627\u0635\u0644 \u0645\u0639\u064A",lang_toggle_aria:"\u0627\u062E\u062A\u064A\u0627\u0631 \u0627\u0644\u0644\u063A\u0629",theme_toggle_aria:"\u062A\u0628\u062F\u064A\u0644 \u0627\u0644\u0648\u0636\u0639 \u0627\u0644\u0644\u064A\u0644\u064A / \u0627\u0644\u0646\u0647\u0627\u0631\u064A",scroll_top_aria:"\u0627\u0644\u0639\u0648\u062F\u0629 \u0625\u0644\u0649 \u0627\u0644\u0623\u0639\u0644\u0649",toast_theme_light:"\u062A\u0645 \u062A\u0641\u0639\u064A\u0644 \u0627\u0644\u0648\u0636\u0639 \u0627\u0644\u0646\u0647\u0627\u0631\u064A \u2600\uFE0F",toast_theme_dark:"\u062A\u0645 \u062A\u0641\u0639\u064A\u0644 \u0627\u0644\u0648\u0636\u0639 \u0627\u0644\u0644\u064A\u0644\u064A \u{1F319}",toast_lang_switched:"\u062A\u0645 \u0627\u0644\u062A\u062D\u0648\u064A\u0644 \u0625\u0644\u0649 \u0627\u0644\u0644\u063A\u0629 \u0627\u0644\u0639\u0631\u0628\u064A\u0629 \u{1F1EA}\u{1F1EC}",hero_motto:"\u0627\u0644\u0623\u062D\u0644\u0627\u0645 \u0644\u064A\u0633\u062A \u0642\u0627\u0628\u0644\u0629 \u0644\u0644\u062A\u0641\u0627\u0648\u0636",hero_explore:"\u0627\u0633\u062A\u0643\u0634\u0641",hero_explore_aria:"\u0627\u0644\u062A\u0645\u0631\u064A\u0631 \u0644\u0623\u0633\u0641\u0644 \u0625\u0644\u0649 \u0642\u0633\u0645 \u0639\u0646\u0651\u064A",social_github:"GitHub",social_linkedin:"LinkedIn",social_resume:"\u0627\u0644\u0633\u064A\u0631\u0629 \u0627\u0644\u0630\u0627\u062A\u064A\u0629",social_email:"\u0627\u0644\u0628\u0631\u064A\u062F \u0627\u0644\u0625\u0644\u0643\u062A\u0631\u0648\u0646\u064A",about_status:"\u0641\u064A \u0645\u0635\u0631 \u2022 \u0645\u062A\u0627\u062D\u0629 \u0644\u0644\u0639\u0645\u0644",about_hi:"\u0623\u0647\u0644\u0627\u064B\u060C \u0623\u0646\u0627",about_name:"\u0646\u0627\u0646\u0633\u064A \u0623\u062D\u0645\u062F",about_quote:"\u0645\u0637\u0648\u0631\u0629 \u0628\u0627\u0643 \u0625\u0646\u062F .NET \u0634\u063A\u0648\u0641\u0629 \u0645\u0646 \u0645\u0635\u0631\u060C \u0645\u062A\u062E\u0635\u0635\u0629 \u0641\u064A \u0628\u0646\u0627\u0621 \u0648\u0627\u062C\u0647\u0627\u062A \u0628\u0631\u0645\u062C\u064A\u0629 \u0646\u0638\u064A\u0641\u0629 \u0648\u0642\u0627\u0628\u0644\u0629 \u0644\u0644\u062A\u0637\u0648\u064A\u0631 \u0648\u062D\u0644\u0648\u0644 \u0642\u0648\u0627\u0639\u062F \u0628\u064A\u0627\u0646\u0627\u062A \u0639\u0627\u0644\u064A\u0629 \u0627\u0644\u0623\u062F\u0627\u0621. \u0623\u0633\u0639\u0649 \u062F\u0627\u0626\u0645\u064B\u0627 \u0644\u062A\u062D\u0648\u064A\u0644 \u0627\u0644\u0645\u0634\u0643\u0644\u0627\u062A \u0627\u0644\u0645\u0639\u0642\u062F\u0629 \u0625\u0644\u0649 \u0643\u0648\u062F \u0623\u0646\u064A\u0642 \u0648\u0633\u0647\u0644 \u0627\u0644\u0635\u064A\u0627\u0646\u0629.",about_body:"\u0623\u0642\u0648\u0645 \u0628\u0628\u0646\u0627\u0621 \u0648\u0627\u062C\u0647\u0627\u062A \u0628\u0631\u0645\u062C\u064A\u0629 \u0646\u0638\u064A\u0641\u0629 \u0648\u0642\u0627\u0628\u0644\u0629 \u0644\u0644\u062A\u0648\u0633\u0639 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 <strong>.NET</strong> \u0645\u0639 \u0642\u0648\u0627\u0639\u062F \u0628\u064A\u0627\u0646\u0627\u062A <strong>SQL Server</strong> \u0639\u0627\u0644\u064A\u0629 \u0627\u0644\u0623\u062F\u0627\u0621\u060C \u0648\u0623\u062D\u062F\u062B \u0623\u062F\u0648\u0627\u062A \u0627\u0644\u062A\u0637\u0648\u064A\u0631 \u0645\u062B\u0644 <strong>Docker</strong> \u0648 <strong>GitHub</strong>.",btn_projects:"\u0627\u0644\u0645\u0634\u0627\u0631\u064A\u0639",btn_contact:"\u062A\u0648\u0627\u0635\u0644 \u0645\u0639\u064A",stat_fresh_val:"\u062D\u062F\u064A\u062B\u0629 \u062A\u062E\u0631\u062C",stat_exp:"\u0633\u0646\u0648\u0627\u062A \u062E\u0628\u0631\u0629",stat_projects:"\u0645\u0634\u0627\u0631\u064A\u0639",stat_clients:"\u0639\u0645\u0644\u0627\u0621",exp_title:'\u0627\u0644\u062E\u0628\u0631\u0627\u062A <span class="italic-accent">\u0627\u0644\u0645\u0647\u0646\u064A\u0629.</span>',exp_c1_title:"\u0645\u0628\u0627\u062F\u0631\u0629 \u0631\u0648\u0627\u062F \u0645\u0635\u0631 \u0627\u0644\u0631\u0642\u0645\u064A\u0629 - DEPI",exp_c1_sub:"\u0628\u0631\u0646\u0627\u0645\u062C \u0627\u0644\u062A\u062F\u0631\u064A\u0628 NXT",exp_c1_tag:"\u062A\u062F\u0631\u064A\u0628",exp_c1_desc:"\u0627\u0644\u062A\u0631\u0643\u064A\u0632 \u0639\u0644\u0649 \u0645\u0634\u0627\u0631\u064A\u0639 \u0627\u0644\u0628\u0627\u0643 \u0625\u0646\u062F \u0627\u0644\u0639\u0645\u0644\u064A\u0629\u060C \u0648\u062A\u0646\u0638\u064A\u0645 \u0639\u0645\u0644 \u0627\u0644\u0641\u0631\u0642\u060C \u0648\u062A\u0637\u0628\u064A\u0642 \u0623\u0641\u0636\u0644 \u0645\u0639\u0627\u064A\u064A\u0631 \u0627\u0644\u062C\u0627\u0647\u0632\u064A\u0629 \u0644\u0644\u0625\u0646\u062A\u0627\u062C \u0641\u064A \u0628\u064A\u0626\u0629 \u0627\u062D\u062A\u0631\u0627\u0641\u064A\u0629.",exp_c2_title:"\u0645\u0637\u0648\u0631\u0629 \u0628\u0627\u0643 \u0625\u0646\u062F \u062D\u0631\u0651\u0629 (Freelancer)",exp_c2_sub:".NET Core \u0648\u0647\u0646\u062F\u0633\u0629 \u0627\u0644\u0623\u0646\u0638\u0645\u0629",exp_c2_tag:"2026 - \u062D\u062A\u0649 \u0627\u0644\u0622\u0646",exp_b1:"\u0628\u0646\u0627\u0621 \u0648\u0635\u064A\u0627\u0646\u0629 \u0648\u0627\u062C\u0647\u0627\u062A \u0628\u0631\u0645\u062C\u0629 \u062A\u0637\u0628\u064A\u0642\u0627\u062A REST \u0642\u0648\u064A\u0629 \u0648\u0633\u0631\u064A\u0639\u0629 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 ASP.NET Core \u0644\u0639\u062F\u0629 \u0639\u0645\u0644\u0627\u0621.",exp_b2:"\u062A\u0635\u0645\u064A\u0645 \u0648\u062A\u062D\u0633\u064A\u0646 \u0627\u0633\u062A\u0639\u0644\u0627\u0645\u0627\u062A \u0648\u062C\u062F\u0627\u0648\u0644 \u0648\u0625\u062C\u0631\u0627\u0621\u0627\u062A SQL Server \u0644\u0636\u0645\u0627\u0646 \u0623\u0639\u0644\u0649 \u0623\u062F\u0627\u0621 \u0648\u0627\u0633\u062A\u0642\u0631\u0627\u0631.",exp_b3:"\u062A\u0637\u0648\u064A\u0631 \u062A\u0637\u0628\u064A\u0642\u0627\u062A \u0648\u0641\u0642 \u0645\u0639\u0645\u0627\u0631\u064A\u0629 \u0628\u0631\u0645\u062C\u064A\u0629 \u0646\u0638\u064A\u0641\u0629 (Clean Architecture) \u0645\u0639 \u0625\u062F\u0627\u0631\u0629 \u062F\u0642\u064A\u0642\u0629 \u0644\u0644\u0625\u0635\u062F\u0627\u0631\u0627\u062A.",exp_b4:"\u062A\u0637\u0628\u064A\u0642 \u0645\u0646\u0637\u0642 \u0623\u0639\u0645\u0627\u0644 \u0645\u062A\u0642\u062F\u0645 \u0648\u0627\u0644\u062A\u062D\u0642\u0642 \u0627\u0644\u0635\u0627\u0631\u0645 \u0645\u0646 \u0635\u062D\u0629 \u0627\u0644\u0628\u064A\u0627\u0646\u0627\u062A \u0648\u0625\u062F\u0627\u0631\u0629 \u0645\u0648\u062D\u062F\u0629 \u0644\u0644\u0623\u062E\u0637\u0627\u0621.",exp_b5:"\u062F\u0645\u062C \u0648\u0627\u062C\u0647\u0627\u062A \u0627\u0644\u0628\u0627\u0643 \u0625\u0646\u062F \u0628\u0633\u0644\u0627\u0633\u0629 \u0645\u0639 \u0648\u0627\u062C\u0647\u0627\u062A \u0627\u0644\u0645\u0633\u062A\u062E\u062F\u0645 \u0627\u0644\u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 HTML \u0648 CSS \u0648 JavaScript.",exp_b6:"\u0627\u0633\u062A\u062E\u062F\u0627\u0645 \u062A\u0642\u0646\u064A\u0627\u062A Docker \u0644\u0628\u0646\u0627\u0621 \u0628\u064A\u0626\u0627\u062A \u062A\u0634\u063A\u064A\u0644 \u0645\u0639\u0632\u0648\u0644\u0629 \u0648\u0636\u0645\u0627\u0646 \u0646\u0634\u0631 \u0622\u0645\u0646 \u0648\u0645\u0633\u062A\u0642\u0631.",work_title:'\u0645\u062E\u062A\u0627\u0631\u0627\u062A \u0645\u0646 <span class="italic-accent">\u0645\u0634\u0627\u0631\u064A\u0639\u064A</span>',proj_prev_aria:"\u0627\u0644\u0645\u0634\u0631\u0648\u0639 \u0627\u0644\u0633\u0627\u0628\u0642",proj_next_aria:"\u0627\u0644\u0645\u0634\u0631\u0648\u0639 \u0627\u0644\u062A\u0627\u0644\u064A",proj_card_details:"\u062A\u0641\u0627\u0635\u064A\u0644",work_banner:"\u0627\u0633\u062A\u0643\u0634\u0641 \u0627\u0644\u0645\u0632\u064A\u062F \u0645\u0646 \u0627\u0644\u0623\u0639\u0645\u0627\u0644 \u0627\u0644\u0628\u0631\u0645\u062C\u064A\u0629 \u0639\u0644\u0649 <strong>GitHub</strong>",services_title:'\u0627\u0644\u062E\u062F\u0645\u0627\u062A <span class="italic-accent">\u0648\u0627\u0644\u0645\u0647\u0627\u0631\u0627\u062A.</span>',srv1_name:"\u062A\u0637\u0648\u064A\u0631 \u0627\u0644\u0628\u0627\u0643 \u0625\u0646\u062F",srv1_desc:"\u0628\u0646\u0627\u0621 \u0648\u0627\u062C\u0647\u0627\u062A \u0628\u0631\u0645\u062C\u064A\u0629 RESTful \u0642\u0648\u064A\u0629 \u0648\u0642\u0627\u0628\u0644\u0629 \u0644\u0644\u062A\u0648\u0633\u0639 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 ASP.NET Core \u0648\u0645\u0639\u0645\u0627\u0631\u064A\u0629 \u0646\u0638\u064A\u0641\u0629.",srv2_name:"\u0642\u0648\u0627\u0639\u062F \u0627\u0644\u0628\u064A\u0627\u0646\u0627\u062A",srv2_desc:"\u062A\u0635\u0645\u064A\u0645 \u0645\u062E\u0637\u0637\u0627\u062A \u0642\u0648\u0627\u0639\u062F \u0628\u064A\u0627\u0646\u0627\u062A SQL Server \u0645\u062D\u0633\u0646\u0629 \u0648\u0625\u062C\u0631\u0627\u0621\u0627\u062A \u0645\u062E\u0632\u0646\u0629 \u0644\u062A\u062D\u0642\u064A\u0642 \u0623\u0639\u0644\u0649 \u0623\u062F\u0627\u0621.",srv3_name:"\u062F\u064A\u0641 \u0623\u0648\u0628\u0633 (DevOps)",srv3_desc:"\u0628\u0646\u0627\u0621 \u062D\u0627\u0648\u064A\u0627\u062A \u0627\u0644\u062A\u0637\u0628\u064A\u0642\u0627\u062A \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 Docker \u0648\u0625\u062F\u0627\u0631\u0629 \u062F\u0648\u0631\u0629 \u062D\u064A\u0627\u0629 \u0627\u0644\u0643\u0648\u062F \u0639\u0628\u0631 GitHub.",srv4_name:"\u0627\u0644\u0631\u0628\u0637 \u0648\u0627\u0644\u062A\u0643\u0627\u0645\u0644",srv4_desc:"\u062F\u0645\u062C \u0648\u0627\u062C\u0647\u0627\u062A \u0627\u0644\u0628\u0627\u0643 \u0625\u0646\u062F \u0645\u0639 \u0627\u0644\u0648\u0627\u062C\u0647\u0627\u062A \u0627\u0644\u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 EF Core \u0648\u0623\u062D\u062F\u062B \u0627\u0644\u0623\u0646\u0645\u0627\u0637.",contact_title:'\u0644\u062F\u064A\u0643 \u0641\u0643\u0631\u0629 \u0623\u0648 \u0645\u0634\u0631\u0648\u0639\u061F <br /><span class="italic-accent">\u062F\u0639\u0646\u0627 \u0646\u062A\u062D\u062F\u062B.</span>',contact_linkedin_lbl:"\u0627\u0644\u0634\u0628\u0643\u0629 \u0627\u0644\u0645\u0647\u0646\u064A\u0629",contact_github_lbl:"\u0645\u0633\u062A\u0648\u062F\u0639 \u0627\u0644\u0643\u0648\u062F",contact_connect:"\u062A\u0648\u0627\u0635\u0644 \u0645\u0639\u064A",connect_linkedin:"\u0644\u0646\u062A\u0648\u0627\u0635\u0644 \u0645\u0639\u0627\u064B",connect_on_linkedin:"\u0639\u0628\u0631 LinkedIn",connect_email:"\u0627\u0644\u0628\u0631\u064A\u062F \u0627\u0644\u0625\u0644\u0643\u062A\u0631\u0648\u0646\u064A",connect_resume:"\u0627\u0644\u0633\u064A\u0631\u0629 \u0627\u0644\u0630\u0627\u062A\u064A\u0629",connect_cv_dl:"\u062A\u062D\u0645\u064A\u0644 \u0627\u0644\u0633\u064A\u0631\u0629 \u0627\u0644\u0630\u0627\u062A\u064A\u0629",connect_copy_lbl:"\u0646\u0633\u062E \u0627\u0644\u0628\u0631\u064A\u062F",connect_copy_val:"\u0627\u0646\u0642\u0631 \u0644\u0644\u0646\u0633\u062E",connect_copied:"\u062A\u0645 \u0627\u0644\u0646\u0633\u062E!",toast_email_copied:"\u062A\u0645 \u0646\u0633\u062E \u0627\u0644\u0628\u0631\u064A\u062F \u0627\u0644\u0625\u0644\u0643\u062A\u0631\u0648\u0646\u064A \u0628\u0646\u062C\u0627\u062D!",toast_email_failed:"\u062A\u0639\u0630\u0631 \u0646\u0633\u062E \u0627\u0644\u0628\u0631\u064A\u062F.",footer_kicker:"\u0647\u0644 \u0644\u062F\u064A\u0643 \u0641\u0643\u0631\u0629 \u0644\u0645\u0634\u0631\u0648\u0639 \u062C\u062F\u064A\u062F\u061F",footer_build:'\u062F\u0639\u0646\u0627 <span class="italic-accent">\u0646\u0628\u062F\u0623 \u0627\u0644\u0628\u0646\u0627\u0621.</span>',footer_rights:"\xA9 2026 \u0646\u0627\u0646\u0633\u064A \u0623\u062D\u0645\u062F. \u062C\u0645\u064A\u0639 \u0627\u0644\u062D\u0642\u0648\u0642 \u0645\u062D\u0641\u0648\u0638\u0629.",footer_location:"\u0645\u0635\u0631\u060C \u0627\u0644\u0642\u0627\u0647\u0631\u0629",modal_features_title:'<i class="fa-solid fa-circle-check"></i> \u0623\u0628\u0631\u0632 \u0627\u0644\u0645\u0645\u064A\u0632\u0627\u062A \u0648\u0627\u0644\u062A\u0641\u0627\u0635\u064A\u0644',modal_live:'\u0645\u0639\u0627\u064A\u0646\u0629 \u062D\u064A\u0629 <span class="btn-arrow">\u2190</span>',modal_git:"\u0643\u0648\u062F \u0627\u0644\u0645\u0634\u0631\u0648\u0639",modal_close_aria:"\u0625\u063A\u0644\u0627\u0642"},de:{nav_home:"Startseite",nav_about:"\xDCber mich",nav_experience:"Erfahrung",nav_work:"Projekte",nav_services:"Leistungen",nav_contact:"Kontakt",lang_toggle_aria:"Sprache ausw\xE4hlen",theme_toggle_aria:"Design umschalten (Hell/Dunkel)",scroll_top_aria:"Nach oben scrollen",toast_theme_light:"Helles Design aktiviert \u2600\uFE0F",toast_theme_dark:"Dunkles Design aktiviert \u{1F319}",toast_lang_switched:"Auf Deutsch umgestellt \u{1F1E9}\u{1F1EA}",hero_motto:"TR\xC4UME SIND NICHT VERHANDELBAR",hero_explore:"ENTDECKEN",hero_explore_aria:"Nach unten scrollen zu \xDCber mich",social_github:"GitHub",social_linkedin:"LinkedIn",social_resume:"Lebenslauf",social_email:"E-Mail",about_status:"IN \xC4GYPTEN \u2022 OFFEN F\xDCR ANGEBOTE",about_hi:"Hallo, ich bin",about_name:"Nancy Ahmed",about_quote:"Eine leidenschaftliche .NET Backend-Entwicklerin aus \xC4gypten, spezialisiert auf saubere, skalierbare APIs und hochperformante Datenbankl\xF6sungen. Ich liebe es, komplexe Aufgaben in eleganten, wartbaren Code zu verwandeln.",about_body:"Ich entwickle saubere, skalierbare <strong>.NET</strong> Backend-APIs mit leistungsorientiertem <strong>SQL Server</strong> und modernen Tools wie <strong>Docker</strong> und <strong>GitHub</strong>.",btn_projects:"Projekte",btn_contact:"Kontakt",stat_fresh_val:"Absolventin",stat_exp:"Jahre Erf.",stat_projects:"Projekte",stat_clients:"Kunden",exp_title:'Berufliche <span class="italic-accent">Erfahrung.</span>',exp_c1_title:"DEPI - Digital Egypt Pioneers Initiative",exp_c1_sub:"NXT-Trainingsprogramm",exp_c1_tag:"Weiterbildung",exp_c1_desc:"Fokus auf praxisnahe Backend-Projekte, Team-Workflows und Produktionsreife in einem strukturierten professionellen Umfeld.",exp_c2_title:"Freiberufliche Backend-Entwicklerin",exp_c2_sub:".NET Core & Reverse Engineering",exp_c2_tag:"2026 - Heute",exp_b1:"Entwicklung und Wartung robuster REST-APIs mit ASP.NET Core f\xFCr mehrere Auftraggeber.",exp_b2:"Design und Optimierung von SQL Server-Abfragen, Schemas und Prozeduren f\xFCr den zuverl\xE4ssigen Produktiveinsatz.",exp_b3:"Bereitstellung modularer Backend-Architekturen nach Clean-Architecture-Mustern und versionierten Releases.",exp_b4:"Implementierung komplexer Gesch\xE4ftslogik, strenger Datenvalidierung und einheitlicher Fehlerbehandlung.",exp_b5:"Integration von Backend-APIs in dynamische Frontend-Oberfl\xE4chen mit HTML, CSS und JavaScript.",exp_b6:"Anwendung von Docker-Konzepten f\xFCr containerisierte Anwendungsumgebungen und verl\xE4ssliche Deployments.",work_title:'Ausgew\xE4hlte <span class="italic-accent">Projekte</span>',proj_prev_aria:"Vorheriges Projekt",proj_next_aria:"N\xE4chstes Projekt",proj_card_details:"Details",work_banner:"Weitere Entwicklungen auf <strong>GitHub</strong> entdecken",services_title:'Leistungen & <span class="italic-accent">Kompetenzen.</span>',srv1_name:"Backend-Entwicklung",srv1_desc:"Entwicklung robuster, skalierbarer REST-APIs mit ASP.NET Core und Clean Architecture.",srv2_name:"Datenbanken",srv2_desc:"Design optimierter SQL Server-Schemas und Stored Procedures f\xFCr maximale Performance.",srv3_name:"DevOps",srv3_desc:"Containerisierung von Anwendungen mit Docker und Release-Management \xFCber GitHub Workflows.",srv4_name:"Integration",srv4_desc:"Anbindung von Backend-APIs an Frontend-Oberfl\xE4chen mittels EF Core und moderner Entwurfsmuster.",contact_title:'Haben Sie ein Projekt? <br /><span class="italic-accent">Lassen Sie uns sprechen.</span>',contact_linkedin_lbl:"Berufliches Netzwerk",contact_github_lbl:"Code-Repository",contact_connect:"Kontakt aufnehmen",connect_linkedin:"Vernetzen",connect_on_linkedin:"auf LinkedIn",connect_email:"E-Mail",connect_resume:"Lebenslauf",connect_cv_dl:"CV herunterladen",connect_copy_lbl:"E-Mail kopieren",connect_copy_val:"Klicken zum Kopieren",connect_copied:"Kopiert!",toast_email_copied:"E-Mail in die Zwischenablage kopiert!",toast_email_failed:"E-Mail konnte nicht kopiert werden.",footer_kicker:"HABEN SIE EINE PROJEKTIDEE?",footer_build:'Lassen Sie uns <span class="italic-accent">starten.</span>',footer_rights:"\xA9 2026 NANCY AHMED. ALLE RECHTE VORBEHALTEN.",footer_location:"\xC4GYPTEN, KAIRO",modal_features_title:'<i class="fa-solid fa-circle-check"></i> Wichtigste Highlights & Funktionen',modal_live:'Live-Demo <span class="btn-arrow">\u2192</span>',modal_git:"Quellcode",modal_close_aria:"Schlie\xDFen"}};var L_="portfolio_lang",zw=["ar","en","de"],P_="en";function Gw(){try{let n=localStorage.getItem(L_);return n&&zw.includes(n)?n:P_}catch{return P_}}var cn=class n{document=ce(ht);currentLang=It(Gw());lang=this.currentLang.asReadonly();isRtl=Ft(()=>this.currentLang()==="ar");dict=Ft(()=>N_[this.currentLang()]);constructor(){xi(()=>this.writeDocumentAttributes(this.currentLang()))}set(e){this.currentLang.set(e)}translate(e){return this.dict()[e]}writeDocumentAttributes(e){let t=e==="ar"?"rtl":"ltr";this.document.documentElement.setAttribute("lang",e),this.document.documentElement.setAttribute("dir",t),this.document.body.setAttribute("dir",t);try{localStorage.setItem(L_,e)}catch{}}static \u0275fac=function(t){return new(t||n)};static \u0275prov=gt({token:n,factory:n.\u0275fac,providedIn:"root"})};var k_="portfolio_theme",O_="dark";function jw(){try{return localStorage.getItem(k_)==="light"?"light":O_}catch{return O_}}var Xc=class n{document=ce(ht);currentTheme=It(jw());theme=this.currentTheme.asReadonly();isLight=Ft(()=>this.currentTheme()==="light");constructor(){xi(()=>this.apply(this.currentTheme()))}toggle(){this.currentTheme.update(e=>e==="light"?"dark":"light")}apply(e){this.document.documentElement.setAttribute("data-theme",e),this.document.body.setAttribute("data-theme",e);try{localStorage.setItem(k_,e)}catch{}}static \u0275fac=function(t){return new(t||n)};static \u0275prov=gt({token:n,factory:n.\u0275fac,providedIn:"root"})};var Ww=2500,qi=class n{currentMessage=It("");currentVisible=It(!1);timer;message=this.currentMessage.asReadonly();visible=this.currentVisible.asReadonly();show(e){this.currentMessage.set(e),this.currentVisible.set(!0),clearTimeout(this.timer),this.timer=setTimeout(()=>this.currentVisible.set(!1),Ww)}static \u0275fac=function(t){return new(t||n)};static \u0275prov=gt({token:n,factory:n.\u0275fac,providedIn:"root"})};var $w=(n,e)=>e.code;function qw(n,e){if(n&1){let t=Do();d(0,`
      `),Ae(1,"button",7),Ro("click",function(){let r=wr(t).$implicit,o=Ti();return Tr(o.selectLanguage(r.code))}),d(2,`
        `),Ae(3,"span",8),d(4),De(),d(5,`
        `),Be(6,"i",9),d(7,`
      `),De(),d(8,`
      `)}if(n&2){let t=e.$implicit,i=Ti();Z(),Pt("active",i.language.lang()===t.code),bi("data-lang",t.code)("aria-selected",i.language.lang()===t.code),Z(3),Wt(t.label)}}var Yc=class n{language=ce(cn);theme=ce(Xc);toast=ce(qi);document=ce(ht);languages=[{code:"ar",label:"\u0627\u0644\u0639\u0631\u0628\u064A\u0629"},{code:"en",label:"English"},{code:"de",label:"Deutsch"}];menuOpen=It(!1);themeLabel=Ft(()=>this.theme.isLight()?this.language.translate("theme_switch_dark")??"Switch to dark theme":this.language.translate("theme_switch_light")??"Switch to light theme");constructor(){this.document.addEventListener("click",this.onDocumentClick),this.document.addEventListener("keydown",this.onKeydown)}ngOnDestroy(){this.document.removeEventListener("click",this.onDocumentClick),this.document.removeEventListener("keydown",this.onKeydown)}toggleMenu(e){e.stopPropagation(),this.menuOpen.update(t=>!t)}selectLanguage(e){this.language.set(e),this.menuOpen.set(!1),this.toast.show(this.language.translate("toast_lang_switched")??"Switched to English \u{1F310}")}toggleTheme(){this.theme.toggle()}onDocumentClick=e=>{!this.menuOpen()||e.target?.closest("#langMenu, #langCtrlBtn")||this.menuOpen.set(!1)};onKeydown=e=>{e.key==="Escape"&&this.menuOpen()&&(this.menuOpen.set(!1),this.document.getElementById("langCtrlBtn")?.focus())};static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-top-controls"]],decls:21,vars:9,consts:[["id","topControls","dir","ltr",1,"top-controls"],[1,"lang-ctrl-wrap"],["type","button","id","langCtrlBtn","aria-label","Select Language","aria-haspopup","true","title","Language",1,"ctrl-icon-btn",3,"click"],["aria-hidden","true",1,"fa-solid","fa-globe"],["id","langMenu","role","menu","aria-label","Language selection",1,"lang-menu"],["type","button","id","themeCtrlBtn",1,"ctrl-icon-btn",3,"click"],["id","themeCtrlIcon","aria-hidden","true",1,"fa-solid"],["type","button","role","menuitem",1,"lang-menu-item",3,"click"],[1,"lang-name"],["aria-hidden","true",1,"fa-solid","fa-check","lang-check"]],template:function(t,i){t&1&&(Ae(0,"div",0),d(1,`
  `),Ae(2,"div",1),d(3,`
    `),Ae(4,"button",2),Ro("click",function(o){return i.toggleMenu(o)}),d(5,`
      `),Be(6,"i",3),d(7,`
    `),De(),d(8,`
    `),Ae(9,"div",4),d(10,`
      `),Mi(11,qw,9,5,null,null,$w),De(),d(13,`
  `),De(),d(14,`
  `),Ae(15,"button",5),Ro("click",function(){return i.toggleTheme()}),d(16,`
    `),Be(17,"i",6),d(18,`
  `),De(),d(19,`
`),De(),d(20,`
`)),t&2&&(Z(4),bi("aria-expanded",i.menuOpen()),Z(5),Pt("open",i.menuOpen()),Z(2),wi(i.languages),Z(4),bi("aria-label",i.themeLabel())("title",i.themeLabel()),Z(2),Pt("fa-sun",!i.theme.isLight())("fa-moon",i.theme.isLight()))},encapsulation:2})};var Vt=class n{appTranslate=Bc.required();host=ce(Wn);language=ce(cn);constructor(){xi(()=>{let e=this.language.dict()[this.appTranslate()];e!==void 0&&(this.host.nativeElement.textContent=e)})}static \u0275fac=function(t){return new(t||n)};static \u0275dir=Nr({type:n,selectors:[["","appTranslate",""]],inputs:{appTranslate:[1,"appTranslate"]}})},Xt=class n{appTranslateHtml=Bc.required();host=ce(Wn);language=ce(cn);constructor(){xi(()=>{let e=this.language.dict()[this.appTranslateHtml()];e!==void 0&&(this.host.nativeElement.innerHTML=e)})}static \u0275fac=function(t){return new(t||n)};static \u0275dir=Nr({type:n,selectors:[["","appTranslateHtml",""]],inputs:{appTranslateHtml:[1,"appTranslateHtml"]}})},ai=class n{appTranslateAria=Bc.required();host=ce(Wn);language=ce(cn);constructor(){xi(()=>{let e=this.language.dict()[this.appTranslateAria()];e!==void 0&&this.host.nativeElement.setAttribute("aria-label",e)})}static \u0275fac=function(t){return new(t||n)};static \u0275dir=Nr({type:n,selectors:[["","appTranslateAria",""]],inputs:{appTranslateAria:[1,"appTranslateAria"]}})};var Xw=["home","about","experience","work","services","contact"],Yw=220,Zc=class n{activeSection=It("home");constructor(){window.addEventListener("scroll",this.onScroll,{passive:!0}),this.onScroll()}ngOnDestroy(){window.removeEventListener("scroll",this.onScroll)}onScroll=()=>{let e=window.scrollY+Yw,t="";for(let i of Xw){let r=document.getElementById(i);r&&r.offsetTop<=e&&(t=i)}t&&this.activeSection.set(t)};static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-site-nav"]],decls:24,vars:18,consts:[["id","mainNav",1,"nav"],[1,"nav-links"],["href","#home",1,"nav-link",3,"appTranslate"],["href","#about",1,"nav-link",3,"appTranslate"],["href","#experience",1,"nav-link",3,"appTranslate"],["href","#work",1,"nav-link",3,"appTranslate"],["href","#services",1,"nav-link",3,"appTranslate"],["href","#contact",1,"nav-link",3,"appTranslate"]],template:function(t,i){t&1&&(b(0,"nav",0),d(1,`
  `),b(2,"div",1),d(3,`
    `),b(4,"a",2),d(5,"Home"),w(),d(6,`
    `),b(7,"a",3),d(8,"About"),w(),d(9,`
    `),b(10,"a",4),d(11,"Experience"),w(),d(12,`
    `),b(13,"a",5),d(14,"Work"),w(),d(15,`
    `),b(16,"a",6),d(17,"Services"),w(),d(18,`
    `),b(19,"a",7),d(20,"Contact"),w(),d(21,`
  `),w(),d(22,`
`),w(),d(23,`
`)),t&2&&(Z(4),Pt("active",i.activeSection()==="home"),oe("appTranslate","nav_home"),Z(3),Pt("active",i.activeSection()==="about"),oe("appTranslate","nav_about"),Z(3),Pt("active",i.activeSection()==="experience"),oe("appTranslate","nav_experience"),Z(3),Pt("active",i.activeSection()==="work"),oe("appTranslate","nav_work"),Z(3),Pt("active",i.activeSection()==="services"),oe("appTranslate","nav_services"),Z(3),Pt("active",i.activeSection()==="contact"),oe("appTranslate","nav_contact"))},dependencies:[Vt],encapsulation:2})};var Kc=class n{host=ce(Wn);document=ce(ht);letters=[];resizeFrame=0;cleanups=[];ngAfterViewInit(){let e=this.host.nativeElement,t=(e.textContent??"").trim();if(!t)return;this.whenFontsSettle().then(()=>this.reveal(e,t));let i=()=>{cancelAnimationFrame(this.resizeFrame),this.resizeFrame=requestAnimationFrame(()=>this.measureFill())};window.addEventListener("resize",i),this.cleanups.push(()=>window.removeEventListener("resize",i))}ngOnDestroy(){cancelAnimationFrame(this.resizeFrame);for(let e of this.cleanups)e()}whenFontsSettle(){let e=this.document.fonts;if(!e?.ready)return Promise.resolve();let t=new Promise(i=>setTimeout(i,400));return Promise.race([e.ready.then(()=>{}),t]).catch(()=>{})}reveal(e,t){let i=this.measureText(e);e.textContent="",Array.from(t).forEach((o,s)=>{let a=this.document.createElement("span");a.className="hero-letter",a.textContent=o,a.style.setProperty("--i",`${s}`),a.style.setProperty("--dir",s%2===0?"-1":"1"),e.appendChild(a),this.letters.push(a)}),e.classList.add("is-split");let r=0;this.letters.forEach((o,s)=>{let a=i[s];if(a===void 0)return;let c=o.getBoundingClientRect().left-e.getBoundingClientRect().left,l=a-c,u=l-r;r=l,Math.abs(u)>.05&&(o.style.marginLeft=`${u.toFixed(2)}px`)}),this.measureFill(),e.classList.add("is-revealing")}measureText(e){let t=e.firstChild,i=e.getBoundingClientRect();if(!t||t.nodeType!==Node.TEXT_NODE)return[];let r=t.textContent??"",o=[];for(let s=0;s<r.length;s+=1){let a=this.document.createRange();a.setStart(t,s),a.setEnd(t,s+1),o.push(a.getBoundingClientRect().left-i.left)}return o}measureFill(){let e=this.host.nativeElement,t=e.offsetLeft,i=e.offsetWidth;if(!(!i||!this.letters.length)){e.style.setProperty("--box-w",`${i}`);for(let r of this.letters){let o=r.offsetParent===e?r.offsetLeft:r.offsetLeft-t;r.style.setProperty("--dx",`${o}`)}}}static \u0275fac=function(t){return new(t||n)};static \u0275dir=Nr({type:n,selectors:[["","appLetterReveal",""]]})};var Jc=class n{static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-hero-section"]],decls:80,vars:3,consts:[["id","home",1,"hero-cinematic"],[1,"hero-ambient-glow"],[1,"hero-socials-vertical"],["href","https://github.com/nancyahmedzzz","target","_blank","title","GitHub",1,"hero-v-social"],[1,"fa-brands","fa-github"],["href","https://www.linkedin.com/in/nancy-ahmed-/","target","_blank","title","LinkedIn",1,"hero-v-social"],[1,"fa-brands","fa-linkedin-in"],["href","./data/CV.pdf","target","_blank","title","Resume",1,"hero-v-social"],[1,"fa-regular","fa-file-pdf"],["href","mailto:nancy.ahmed.abdelgawad@gmail.com","title","Email",1,"hero-v-social"],[1,"fa-regular","fa-envelope"],[1,"hero-v-line"],[1,"hero-stage"],["aria-hidden","true",1,"hero-name-layer"],["id","heroNameNancy","appLetterReveal","",1,"hero-name-text","hero-name-nancy"],["id","heroNameAhmed","appLetterReveal","",1,"hero-name-text","hero-name-ahmed"],["id","heroPortrait",1,"hero-portrait-wrap","hero-photo"],[1,"hero-portrait-aura"],[1,"hero-portrait-frame"],["id","heroPortraitImg","src","./data/profile-nobg.png","alt","Nancy Ahmed","draggable","false",1,"hero-portrait-img"],[1,"hero-bottom-info"],[1,"hero-motto-card","tagline-pill"],[1,"hero-motto-deco"],[1,"hero-motto-text",3,"appTranslate"],["href","#about","aria-label","Scroll down to About",1,"hero-scroll-cue",3,"appTranslateAria"],[3,"appTranslate"],[1,"fa-solid","fa-chevron-down"]],template:function(t,i){t&1&&(d(0,"    "),b(1,"section",0),d(2,`
      `),Q(3,"div",1),d(4,`

      `),d(5,`
      `),b(6,"div",2),d(7,`
        `),b(8,"a",3),d(9,`
          `),Q(10,"i",4),d(11,`
        `),w(),d(12,`
        `),b(13,"a",5),d(14,`
          `),Q(15,"i",6),d(16,`
        `),w(),d(17,`
        `),b(18,"a",7),d(19,`
          `),Q(20,"i",8),d(21,`
        `),w(),d(22,`
        `),b(23,"a",9),d(24,`
          `),Q(25,"i",10),d(26,`
        `),w(),d(27,`
        `),Q(28,"div",11),d(29,`
      `),w(),d(30,`

      `),d(31,`
      `),b(32,"div",12),d(33,`
        `),d(34,`
        `),b(35,"div",13),d(36,`
          `),b(37,"div",14),d(38,"NANCY"),w(),d(39,`
          `),b(40,"div",15),d(41,"AHMED"),w(),d(42,`
        `),w(),d(43,`

        `),d(44,`
        `),b(45,"div",16),d(46,`
          `),Q(47,"div",17),d(48,`
          `),b(49,"div",18),d(50,`
            `),Q(51,"img",19),d(52,`
          `),w(),d(53,`
        `),w(),d(54,`

        `),d(55,`
        `),b(56,"div",20),d(57,`
          `),b(58,"div",21),d(59,`
            `),b(60,"span",22),d(61,"\u2726"),w(),d(62,`
            `),b(63,"span",23),d(64,"DREAMS ARE NOT NEGOTIABLE"),w(),d(65,`
            `),b(66,"span",22),d(67,"\u2726"),w(),d(68,`
          `),w(),d(69,`
          `),b(70,"a",24),d(71,`
            `),b(72,"span",25),d(73,"EXPLORE"),w(),d(74,`
            `),Q(75,"i",26),d(76,`
          `),w(),d(77,`
        `),w(),d(78,`
      `),w(),d(79,`
    `),w()),t&2&&(Z(63),oe("appTranslate","hero_motto"),Z(7),oe("appTranslateAria","hero_explore_aria"),Z(2),oe("appTranslate","hero_explore"))},dependencies:[Vt,ai,Kc],encapsulation:2})};var Zw=0,F_=1,Kw=2;var B0=1,Jw=2,Ni=3,rr=0,fn=1,Yn=2,nr=0,Yo=1,U_=2,B_=3,H_=4,Qw=5,Hr=100,eT=101,tT=102,nT=103,iT=104,rT=200,oT=201,sT=202,aT=203,Gh=204,jh=205,cT=206,lT=207,uT=208,dT=209,fT=210,hT=211,pT=212,mT=213,gT=214,Wh=0,$h=1,qh=2,Qo=3,Xh=4,Yh=5,Zh=6,Kh=7,H0=0,vT=1,yT=2,ir=0,_T=1,xT=2,ET=3,om=4,ST=5,bT=6,MT=7;var V0=300,es=301,ts=302,Jh=303,Qh=304,Jl=306,ep=1e3,Gr=1001,tp=1002,On=1003,wT=1004;var Qc=1005;var Zn=1006,dh=1007;var jr=1008;var Fi=1009,z0=1010,G0=1011,ia=1012,sm=1013,Wr=1014,Li=1015,la=1016,am=1017,cm=1018,ns=1020,j0=35902,W0=1021,$0=1022,Kn=1023,q0=1024,X0=1025,Zo=1026,is=1027,Y0=1028,lm=1029,Z0=1030,um=1031;var dm=1033,El=33776,Sl=33777,bl=33778,Ml=33779,np=35840,ip=35841,rp=35842,op=35843,sp=36196,ap=37492,cp=37496,lp=37808,up=37809,dp=37810,fp=37811,hp=37812,pp=37813,mp=37814,gp=37815,vp=37816,yp=37817,_p=37818,xp=37819,Ep=37820,Sp=37821,wl=36492,bp=36494,Mp=36495,K0=36283,wp=36284,Tp=36285,Cp=36286;var Cl=2300,Ip=2301,fh=2302,V_=2400,z_=2401,G_=2402;var TT=3200,CT=3201;var J0=0,IT=1,er="",Tn="srgb",ar="srgb-linear",fm="display-p3",Ql="display-p3-linear",Il="linear",St="srgb",Al="rec709",Dl="p3";var Lo=7680;var j_=519,AT=512,DT=513,RT=514,Q0=515,NT=516,PT=517,LT=518,OT=519,W_=35044;var $_="300 es",Oi=2e3,Rl=2001,or=class{addEventListener(e,t){this._listeners===void 0&&(this._listeners={});let i=this._listeners;i[e]===void 0&&(i[e]=[]),i[e].indexOf(t)===-1&&i[e].push(t)}hasEventListener(e,t){if(this._listeners===void 0)return!1;let i=this._listeners;return i[e]!==void 0&&i[e].indexOf(t)!==-1}removeEventListener(e,t){if(this._listeners===void 0)return;let r=this._listeners[e];if(r!==void 0){let o=r.indexOf(t);o!==-1&&r.splice(o,1)}}dispatchEvent(e){if(this._listeners===void 0)return;let i=this._listeners[e.type];if(i!==void 0){e.target=this;let r=i.slice(0);for(let o=0,s=r.length;o<s;o++)r[o].call(this,e);e.target=null}}},Yt=["00","01","02","03","04","05","06","07","08","09","0a","0b","0c","0d","0e","0f","10","11","12","13","14","15","16","17","18","19","1a","1b","1c","1d","1e","1f","20","21","22","23","24","25","26","27","28","29","2a","2b","2c","2d","2e","2f","30","31","32","33","34","35","36","37","38","39","3a","3b","3c","3d","3e","3f","40","41","42","43","44","45","46","47","48","49","4a","4b","4c","4d","4e","4f","50","51","52","53","54","55","56","57","58","59","5a","5b","5c","5d","5e","5f","60","61","62","63","64","65","66","67","68","69","6a","6b","6c","6d","6e","6f","70","71","72","73","74","75","76","77","78","79","7a","7b","7c","7d","7e","7f","80","81","82","83","84","85","86","87","88","89","8a","8b","8c","8d","8e","8f","90","91","92","93","94","95","96","97","98","99","9a","9b","9c","9d","9e","9f","a0","a1","a2","a3","a4","a5","a6","a7","a8","a9","aa","ab","ac","ad","ae","af","b0","b1","b2","b3","b4","b5","b6","b7","b8","b9","ba","bb","bc","bd","be","bf","c0","c1","c2","c3","c4","c5","c6","c7","c8","c9","ca","cb","cc","cd","ce","cf","d0","d1","d2","d3","d4","d5","d6","d7","d8","d9","da","db","dc","dd","de","df","e0","e1","e2","e3","e4","e5","e6","e7","e8","e9","ea","eb","ec","ed","ee","ef","f0","f1","f2","f3","f4","f5","f6","f7","f8","f9","fa","fb","fc","fd","fe","ff"];var hh=Math.PI/180,Ap=180/Math.PI;function ua(){let n=Math.random()*4294967295|0,e=Math.random()*4294967295|0,t=Math.random()*4294967295|0,i=Math.random()*4294967295|0;return(Yt[n&255]+Yt[n>>8&255]+Yt[n>>16&255]+Yt[n>>24&255]+"-"+Yt[e&255]+Yt[e>>8&255]+"-"+Yt[e>>16&15|64]+Yt[e>>24&255]+"-"+Yt[t&63|128]+Yt[t>>8&255]+"-"+Yt[t>>16&255]+Yt[t>>24&255]+Yt[i&255]+Yt[i>>8&255]+Yt[i>>16&255]+Yt[i>>24&255]).toLowerCase()}function un(n,e,t){return Math.max(e,Math.min(t,n))}function kT(n,e){return(n%e+e)%e}function ph(n,e,t){return(1-t)*n+t*e}function Ys(n,e){switch(e.constructor){case Float32Array:return n;case Uint32Array:return n/4294967295;case Uint16Array:return n/65535;case Uint8Array:return n/255;case Int32Array:return Math.max(n/2147483647,-1);case Int16Array:return Math.max(n/32767,-1);case Int8Array:return Math.max(n/127,-1);default:throw new Error("Invalid component type.")}}function ln(n,e){switch(e.constructor){case Float32Array:return n;case Uint32Array:return Math.round(n*4294967295);case Uint16Array:return Math.round(n*65535);case Uint8Array:return Math.round(n*255);case Int32Array:return Math.round(n*2147483647);case Int16Array:return Math.round(n*32767);case Int8Array:return Math.round(n*127);default:throw new Error("Invalid component type.")}}var nt=class n{constructor(e=0,t=0){n.prototype.isVector2=!0,this.x=e,this.y=t}get width(){return this.x}set width(e){this.x=e}get height(){return this.y}set height(e){this.y=e}set(e,t){return this.x=e,this.y=t,this}setScalar(e){return this.x=e,this.y=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;default:throw new Error("index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;default:throw new Error("index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y)}copy(e){return this.x=e.x,this.y=e.y,this}add(e){return this.x+=e.x,this.y+=e.y,this}addScalar(e){return this.x+=e,this.y+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this}subScalar(e){return this.x-=e,this.y-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this}multiply(e){return this.x*=e.x,this.y*=e.y,this}multiplyScalar(e){return this.x*=e,this.y*=e,this}divide(e){return this.x/=e.x,this.y/=e.y,this}divideScalar(e){return this.multiplyScalar(1/e)}applyMatrix3(e){let t=this.x,i=this.y,r=e.elements;return this.x=r[0]*t+r[3]*i+r[6],this.y=r[1]*t+r[4]*i+r[7],this}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this}clamp(e,t){return this.x=Math.max(e.x,Math.min(t.x,this.x)),this.y=Math.max(e.y,Math.min(t.y,this.y)),this}clampScalar(e,t){return this.x=Math.max(e,Math.min(t,this.x)),this.y=Math.max(e,Math.min(t,this.y)),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(Math.max(e,Math.min(t,i)))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this}negate(){return this.x=-this.x,this.y=-this.y,this}dot(e){return this.x*e.x+this.y*e.y}cross(e){return this.x*e.y-this.y*e.x}lengthSq(){return this.x*this.x+this.y*this.y}length(){return Math.sqrt(this.x*this.x+this.y*this.y)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)}normalize(){return this.divideScalar(this.length()||1)}angle(){return Math.atan2(-this.y,-this.x)+Math.PI}angleTo(e){let t=Math.sqrt(this.lengthSq()*e.lengthSq());if(t===0)return Math.PI/2;let i=this.dot(e)/t;return Math.acos(un(i,-1,1))}distanceTo(e){return Math.sqrt(this.distanceToSquared(e))}distanceToSquared(e){let t=this.x-e.x,i=this.y-e.y;return t*t+i*i}manhattanDistanceTo(e){return Math.abs(this.x-e.x)+Math.abs(this.y-e.y)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this}equals(e){return e.x===this.x&&e.y===this.y}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this}rotateAround(e,t){let i=Math.cos(t),r=Math.sin(t),o=this.x-e.x,s=this.y-e.y;return this.x=o*i-s*r+e.x,this.y=o*r+s*i+e.y,this}random(){return this.x=Math.random(),this.y=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y}},Ge=class n{constructor(e,t,i,r,o,s,a,c,l){n.prototype.isMatrix3=!0,this.elements=[1,0,0,0,1,0,0,0,1],e!==void 0&&this.set(e,t,i,r,o,s,a,c,l)}set(e,t,i,r,o,s,a,c,l){let u=this.elements;return u[0]=e,u[1]=r,u[2]=a,u[3]=t,u[4]=o,u[5]=c,u[6]=i,u[7]=s,u[8]=l,this}identity(){return this.set(1,0,0,0,1,0,0,0,1),this}copy(e){let t=this.elements,i=e.elements;return t[0]=i[0],t[1]=i[1],t[2]=i[2],t[3]=i[3],t[4]=i[4],t[5]=i[5],t[6]=i[6],t[7]=i[7],t[8]=i[8],this}extractBasis(e,t,i){return e.setFromMatrix3Column(this,0),t.setFromMatrix3Column(this,1),i.setFromMatrix3Column(this,2),this}setFromMatrix4(e){let t=e.elements;return this.set(t[0],t[4],t[8],t[1],t[5],t[9],t[2],t[6],t[10]),this}multiply(e){return this.multiplyMatrices(this,e)}premultiply(e){return this.multiplyMatrices(e,this)}multiplyMatrices(e,t){let i=e.elements,r=t.elements,o=this.elements,s=i[0],a=i[3],c=i[6],l=i[1],u=i[4],f=i[7],h=i[2],p=i[5],v=i[8],E=r[0],m=r[3],g=r[6],C=r[1],M=r[4],I=r[7],B=r[2],N=r[5],A=r[8];return o[0]=s*E+a*C+c*B,o[3]=s*m+a*M+c*N,o[6]=s*g+a*I+c*A,o[1]=l*E+u*C+f*B,o[4]=l*m+u*M+f*N,o[7]=l*g+u*I+f*A,o[2]=h*E+p*C+v*B,o[5]=h*m+p*M+v*N,o[8]=h*g+p*I+v*A,this}multiplyScalar(e){let t=this.elements;return t[0]*=e,t[3]*=e,t[6]*=e,t[1]*=e,t[4]*=e,t[7]*=e,t[2]*=e,t[5]*=e,t[8]*=e,this}determinant(){let e=this.elements,t=e[0],i=e[1],r=e[2],o=e[3],s=e[4],a=e[5],c=e[6],l=e[7],u=e[8];return t*s*u-t*a*l-i*o*u+i*a*c+r*o*l-r*s*c}invert(){let e=this.elements,t=e[0],i=e[1],r=e[2],o=e[3],s=e[4],a=e[5],c=e[6],l=e[7],u=e[8],f=u*s-a*l,h=a*c-u*o,p=l*o-s*c,v=t*f+i*h+r*p;if(v===0)return this.set(0,0,0,0,0,0,0,0,0);let E=1/v;return e[0]=f*E,e[1]=(r*l-u*i)*E,e[2]=(a*i-r*s)*E,e[3]=h*E,e[4]=(u*t-r*c)*E,e[5]=(r*o-a*t)*E,e[6]=p*E,e[7]=(i*c-l*t)*E,e[8]=(s*t-i*o)*E,this}transpose(){let e,t=this.elements;return e=t[1],t[1]=t[3],t[3]=e,e=t[2],t[2]=t[6],t[6]=e,e=t[5],t[5]=t[7],t[7]=e,this}getNormalMatrix(e){return this.setFromMatrix4(e).invert().transpose()}transposeIntoArray(e){let t=this.elements;return e[0]=t[0],e[1]=t[3],e[2]=t[6],e[3]=t[1],e[4]=t[4],e[5]=t[7],e[6]=t[2],e[7]=t[5],e[8]=t[8],this}setUvTransform(e,t,i,r,o,s,a){let c=Math.cos(o),l=Math.sin(o);return this.set(i*c,i*l,-i*(c*s+l*a)+s+e,-r*l,r*c,-r*(-l*s+c*a)+a+t,0,0,1),this}scale(e,t){return this.premultiply(mh.makeScale(e,t)),this}rotate(e){return this.premultiply(mh.makeRotation(-e)),this}translate(e,t){return this.premultiply(mh.makeTranslation(e,t)),this}makeTranslation(e,t){return e.isVector2?this.set(1,0,e.x,0,1,e.y,0,0,1):this.set(1,0,e,0,1,t,0,0,1),this}makeRotation(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,-i,0,i,t,0,0,0,1),this}makeScale(e,t){return this.set(e,0,0,0,t,0,0,0,1),this}equals(e){let t=this.elements,i=e.elements;for(let r=0;r<9;r++)if(t[r]!==i[r])return!1;return!0}fromArray(e,t=0){for(let i=0;i<9;i++)this.elements[i]=e[i+t];return this}toArray(e=[],t=0){let i=this.elements;return e[t]=i[0],e[t+1]=i[1],e[t+2]=i[2],e[t+3]=i[3],e[t+4]=i[4],e[t+5]=i[5],e[t+6]=i[6],e[t+7]=i[7],e[t+8]=i[8],e}clone(){return new this.constructor().fromArray(this.elements)}},mh=new Ge;function ex(n){for(let e=n.length-1;e>=0;--e)if(n[e]>=65535)return!0;return!1}function ra(n){return document.createElementNS("http://www.w3.org/1999/xhtml",n)}function FT(){let n=ra("canvas");return n.style.display="block",n}var q_={};function Tl(n){n in q_||(q_[n]=!0,console.warn(n))}function UT(n,e,t){return new Promise(function(i,r){function o(){switch(n.clientWaitSync(e,n.SYNC_FLUSH_COMMANDS_BIT,0)){case n.WAIT_FAILED:r();break;case n.TIMEOUT_EXPIRED:setTimeout(o,t);break;default:i()}}setTimeout(o,t)})}function BT(n){let e=n.elements;e[2]=.5*e[2]+.5*e[3],e[6]=.5*e[6]+.5*e[7],e[10]=.5*e[10]+.5*e[11],e[14]=.5*e[14]+.5*e[15]}function HT(n){let e=n.elements;e[11]===-1?(e[10]=-e[10]-1,e[14]=-e[14]):(e[10]=-e[10],e[14]=-e[14]+1)}var X_=new Ge().set(.8224621,.177538,0,.0331941,.9668058,0,.0170827,.0723974,.9105199),Y_=new Ge().set(1.2249401,-.2249404,0,-.0420569,1.0420571,0,-.0196376,-.0786361,1.0982735),Zs={[ar]:{transfer:Il,primaries:Al,luminanceCoefficients:[.2126,.7152,.0722],toReference:n=>n,fromReference:n=>n},[Tn]:{transfer:St,primaries:Al,luminanceCoefficients:[.2126,.7152,.0722],toReference:n=>n.convertSRGBToLinear(),fromReference:n=>n.convertLinearToSRGB()},[Ql]:{transfer:Il,primaries:Dl,luminanceCoefficients:[.2289,.6917,.0793],toReference:n=>n.applyMatrix3(Y_),fromReference:n=>n.applyMatrix3(X_)},[fm]:{transfer:St,primaries:Dl,luminanceCoefficients:[.2289,.6917,.0793],toReference:n=>n.convertSRGBToLinear().applyMatrix3(Y_),fromReference:n=>n.applyMatrix3(X_).convertLinearToSRGB()}},VT=new Set([ar,Ql]),lt={enabled:!0,_workingColorSpace:ar,get workingColorSpace(){return this._workingColorSpace},set workingColorSpace(n){if(!VT.has(n))throw new Error(`Unsupported working color space, "${n}".`);this._workingColorSpace=n},convert:function(n,e,t){if(this.enabled===!1||e===t||!e||!t)return n;let i=Zs[e].toReference,r=Zs[t].fromReference;return r(i(n))},fromWorkingColorSpace:function(n,e){return this.convert(n,this._workingColorSpace,e)},toWorkingColorSpace:function(n,e){return this.convert(n,e,this._workingColorSpace)},getPrimaries:function(n){return Zs[n].primaries},getTransfer:function(n){return n===er?Il:Zs[n].transfer},getLuminanceCoefficients:function(n,e=this._workingColorSpace){return n.fromArray(Zs[e].luminanceCoefficients)}};function Ko(n){return n<.04045?n*.0773993808:Math.pow(n*.9478672986+.0521327014,2.4)}function gh(n){return n<.0031308?n*12.92:1.055*Math.pow(n,.41666)-.055}var Oo,Dp=class{static getDataURL(e){if(/^data:/i.test(e.src)||typeof HTMLCanvasElement>"u")return e.src;let t;if(e instanceof HTMLCanvasElement)t=e;else{Oo===void 0&&(Oo=ra("canvas")),Oo.width=e.width,Oo.height=e.height;let i=Oo.getContext("2d");e instanceof ImageData?i.putImageData(e,0,0):i.drawImage(e,0,0,e.width,e.height),t=Oo}return t.width>2048||t.height>2048?(console.warn("THREE.ImageUtils.getDataURL: Image converted to jpg for performance reasons",e),t.toDataURL("image/jpeg",.6)):t.toDataURL("image/png")}static sRGBToLinear(e){if(typeof HTMLImageElement<"u"&&e instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&e instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&e instanceof ImageBitmap){let t=ra("canvas");t.width=e.width,t.height=e.height;let i=t.getContext("2d");i.drawImage(e,0,0,e.width,e.height);let r=i.getImageData(0,0,e.width,e.height),o=r.data;for(let s=0;s<o.length;s++)o[s]=Ko(o[s]/255)*255;return i.putImageData(r,0,0),t}else if(e.data){let t=e.data.slice(0);for(let i=0;i<t.length;i++)t instanceof Uint8Array||t instanceof Uint8ClampedArray?t[i]=Math.floor(Ko(t[i]/255)*255):t[i]=Ko(t[i]);return{data:t,width:e.width,height:e.height}}else return console.warn("THREE.ImageUtils.sRGBToLinear(): Unsupported image type. No color space conversion applied."),e}},zT=0,Nl=class{constructor(e=null){this.isSource=!0,Object.defineProperty(this,"id",{value:zT++}),this.uuid=ua(),this.data=e,this.dataReady=!0,this.version=0}set needsUpdate(e){e===!0&&this.version++}toJSON(e){let t=e===void 0||typeof e=="string";if(!t&&e.images[this.uuid]!==void 0)return e.images[this.uuid];let i={uuid:this.uuid,url:""},r=this.data;if(r!==null){let o;if(Array.isArray(r)){o=[];for(let s=0,a=r.length;s<a;s++)r[s].isDataTexture?o.push(vh(r[s].image)):o.push(vh(r[s]))}else o=vh(r);i.url=o}return t||(e.images[this.uuid]=i),i}};function vh(n){return typeof HTMLImageElement<"u"&&n instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&n instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&n instanceof ImageBitmap?Dp.getDataURL(n):n.data?{data:Array.from(n.data),width:n.width,height:n.height,type:n.data.constructor.name}:(console.warn("THREE.Texture: Unable to serialize Texture."),{})}var GT=0,Cn=class n extends or{constructor(e=n.DEFAULT_IMAGE,t=n.DEFAULT_MAPPING,i=Gr,r=Gr,o=Zn,s=jr,a=Kn,c=Fi,l=n.DEFAULT_ANISOTROPY,u=er){super(),this.isTexture=!0,Object.defineProperty(this,"id",{value:GT++}),this.uuid=ua(),this.name="",this.source=new Nl(e),this.mipmaps=[],this.mapping=t,this.channel=0,this.wrapS=i,this.wrapT=r,this.magFilter=o,this.minFilter=s,this.anisotropy=l,this.format=a,this.internalFormat=null,this.type=c,this.offset=new nt(0,0),this.repeat=new nt(1,1),this.center=new nt(0,0),this.rotation=0,this.matrixAutoUpdate=!0,this.matrix=new Ge,this.generateMipmaps=!0,this.premultiplyAlpha=!1,this.flipY=!0,this.unpackAlignment=4,this.colorSpace=u,this.userData={},this.version=0,this.onUpdate=null,this.isRenderTargetTexture=!1,this.pmremVersion=0}get image(){return this.source.data}set image(e=null){this.source.data=e}updateMatrix(){this.matrix.setUvTransform(this.offset.x,this.offset.y,this.repeat.x,this.repeat.y,this.rotation,this.center.x,this.center.y)}clone(){return new this.constructor().copy(this)}copy(e){return this.name=e.name,this.source=e.source,this.mipmaps=e.mipmaps.slice(0),this.mapping=e.mapping,this.channel=e.channel,this.wrapS=e.wrapS,this.wrapT=e.wrapT,this.magFilter=e.magFilter,this.minFilter=e.minFilter,this.anisotropy=e.anisotropy,this.format=e.format,this.internalFormat=e.internalFormat,this.type=e.type,this.offset.copy(e.offset),this.repeat.copy(e.repeat),this.center.copy(e.center),this.rotation=e.rotation,this.matrixAutoUpdate=e.matrixAutoUpdate,this.matrix.copy(e.matrix),this.generateMipmaps=e.generateMipmaps,this.premultiplyAlpha=e.premultiplyAlpha,this.flipY=e.flipY,this.unpackAlignment=e.unpackAlignment,this.colorSpace=e.colorSpace,this.userData=JSON.parse(JSON.stringify(e.userData)),this.needsUpdate=!0,this}toJSON(e){let t=e===void 0||typeof e=="string";if(!t&&e.textures[this.uuid]!==void 0)return e.textures[this.uuid];let i={metadata:{version:4.6,type:"Texture",generator:"Texture.toJSON"},uuid:this.uuid,name:this.name,image:this.source.toJSON(e).uuid,mapping:this.mapping,channel:this.channel,repeat:[this.repeat.x,this.repeat.y],offset:[this.offset.x,this.offset.y],center:[this.center.x,this.center.y],rotation:this.rotation,wrap:[this.wrapS,this.wrapT],format:this.format,internalFormat:this.internalFormat,type:this.type,colorSpace:this.colorSpace,minFilter:this.minFilter,magFilter:this.magFilter,anisotropy:this.anisotropy,flipY:this.flipY,generateMipmaps:this.generateMipmaps,premultiplyAlpha:this.premultiplyAlpha,unpackAlignment:this.unpackAlignment};return Object.keys(this.userData).length>0&&(i.userData=this.userData),t||(e.textures[this.uuid]=i),i}dispose(){this.dispatchEvent({type:"dispose"})}transformUv(e){if(this.mapping!==V0)return e;if(e.applyMatrix3(this.matrix),e.x<0||e.x>1)switch(this.wrapS){case ep:e.x=e.x-Math.floor(e.x);break;case Gr:e.x=e.x<0?0:1;break;case tp:Math.abs(Math.floor(e.x)%2)===1?e.x=Math.ceil(e.x)-e.x:e.x=e.x-Math.floor(e.x);break}if(e.y<0||e.y>1)switch(this.wrapT){case ep:e.y=e.y-Math.floor(e.y);break;case Gr:e.y=e.y<0?0:1;break;case tp:Math.abs(Math.floor(e.y)%2)===1?e.y=Math.ceil(e.y)-e.y:e.y=e.y-Math.floor(e.y);break}return this.flipY&&(e.y=1-e.y),e}set needsUpdate(e){e===!0&&(this.version++,this.source.needsUpdate=!0)}set needsPMREMUpdate(e){e===!0&&this.pmremVersion++}};Cn.DEFAULT_IMAGE=null;Cn.DEFAULT_MAPPING=V0;Cn.DEFAULT_ANISOTROPY=1;var At=class n{constructor(e=0,t=0,i=0,r=1){n.prototype.isVector4=!0,this.x=e,this.y=t,this.z=i,this.w=r}get width(){return this.z}set width(e){this.z=e}get height(){return this.w}set height(e){this.w=e}set(e,t,i,r){return this.x=e,this.y=t,this.z=i,this.w=r,this}setScalar(e){return this.x=e,this.y=e,this.z=e,this.w=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setZ(e){return this.z=e,this}setW(e){return this.w=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;case 2:this.z=t;break;case 3:this.w=t;break;default:throw new Error("index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;case 2:return this.z;case 3:return this.w;default:throw new Error("index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y,this.z,this.w)}copy(e){return this.x=e.x,this.y=e.y,this.z=e.z,this.w=e.w!==void 0?e.w:1,this}add(e){return this.x+=e.x,this.y+=e.y,this.z+=e.z,this.w+=e.w,this}addScalar(e){return this.x+=e,this.y+=e,this.z+=e,this.w+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this.z=e.z+t.z,this.w=e.w+t.w,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this.z+=e.z*t,this.w+=e.w*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this.z-=e.z,this.w-=e.w,this}subScalar(e){return this.x-=e,this.y-=e,this.z-=e,this.w-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this.z=e.z-t.z,this.w=e.w-t.w,this}multiply(e){return this.x*=e.x,this.y*=e.y,this.z*=e.z,this.w*=e.w,this}multiplyScalar(e){return this.x*=e,this.y*=e,this.z*=e,this.w*=e,this}applyMatrix4(e){let t=this.x,i=this.y,r=this.z,o=this.w,s=e.elements;return this.x=s[0]*t+s[4]*i+s[8]*r+s[12]*o,this.y=s[1]*t+s[5]*i+s[9]*r+s[13]*o,this.z=s[2]*t+s[6]*i+s[10]*r+s[14]*o,this.w=s[3]*t+s[7]*i+s[11]*r+s[15]*o,this}divideScalar(e){return this.multiplyScalar(1/e)}setAxisAngleFromQuaternion(e){this.w=2*Math.acos(e.w);let t=Math.sqrt(1-e.w*e.w);return t<1e-4?(this.x=1,this.y=0,this.z=0):(this.x=e.x/t,this.y=e.y/t,this.z=e.z/t),this}setAxisAngleFromRotationMatrix(e){let t,i,r,o,c=e.elements,l=c[0],u=c[4],f=c[8],h=c[1],p=c[5],v=c[9],E=c[2],m=c[6],g=c[10];if(Math.abs(u-h)<.01&&Math.abs(f-E)<.01&&Math.abs(v-m)<.01){if(Math.abs(u+h)<.1&&Math.abs(f+E)<.1&&Math.abs(v+m)<.1&&Math.abs(l+p+g-3)<.1)return this.set(1,0,0,0),this;t=Math.PI;let M=(l+1)/2,I=(p+1)/2,B=(g+1)/2,N=(u+h)/4,A=(f+E)/4,H=(v+m)/4;return M>I&&M>B?M<.01?(i=0,r=.707106781,o=.707106781):(i=Math.sqrt(M),r=N/i,o=A/i):I>B?I<.01?(i=.707106781,r=0,o=.707106781):(r=Math.sqrt(I),i=N/r,o=H/r):B<.01?(i=.707106781,r=.707106781,o=0):(o=Math.sqrt(B),i=A/o,r=H/o),this.set(i,r,o,t),this}let C=Math.sqrt((m-v)*(m-v)+(f-E)*(f-E)+(h-u)*(h-u));return Math.abs(C)<.001&&(C=1),this.x=(m-v)/C,this.y=(f-E)/C,this.z=(h-u)/C,this.w=Math.acos((l+p+g-1)/2),this}setFromMatrixPosition(e){let t=e.elements;return this.x=t[12],this.y=t[13],this.z=t[14],this.w=t[15],this}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this.z=Math.min(this.z,e.z),this.w=Math.min(this.w,e.w),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this.z=Math.max(this.z,e.z),this.w=Math.max(this.w,e.w),this}clamp(e,t){return this.x=Math.max(e.x,Math.min(t.x,this.x)),this.y=Math.max(e.y,Math.min(t.y,this.y)),this.z=Math.max(e.z,Math.min(t.z,this.z)),this.w=Math.max(e.w,Math.min(t.w,this.w)),this}clampScalar(e,t){return this.x=Math.max(e,Math.min(t,this.x)),this.y=Math.max(e,Math.min(t,this.y)),this.z=Math.max(e,Math.min(t,this.z)),this.w=Math.max(e,Math.min(t,this.w)),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(Math.max(e,Math.min(t,i)))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this.w=Math.floor(this.w),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this.w=Math.ceil(this.w),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this.w=Math.round(this.w),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this.w=Math.trunc(this.w),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this.w=-this.w,this}dot(e){return this.x*e.x+this.y*e.y+this.z*e.z+this.w*e.w}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z+this.w*this.w)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)+Math.abs(this.w)}normalize(){return this.divideScalar(this.length()||1)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this.z+=(e.z-this.z)*t,this.w+=(e.w-this.w)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this.z=e.z+(t.z-e.z)*i,this.w=e.w+(t.w-e.w)*i,this}equals(e){return e.x===this.x&&e.y===this.y&&e.z===this.z&&e.w===this.w}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this.z=e[t+2],this.w=e[t+3],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e[t+2]=this.z,e[t+3]=this.w,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this.z=e.getZ(t),this.w=e.getW(t),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this.w=Math.random(),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z,yield this.w}},Rp=class extends or{constructor(e=1,t=1,i={}){super(),this.isRenderTarget=!0,this.width=e,this.height=t,this.depth=1,this.scissor=new At(0,0,e,t),this.scissorTest=!1,this.viewport=new At(0,0,e,t);let r={width:e,height:t,depth:1};i=Object.assign({generateMipmaps:!1,internalFormat:null,minFilter:Zn,depthBuffer:!0,stencilBuffer:!1,resolveDepthBuffer:!0,resolveStencilBuffer:!0,depthTexture:null,samples:0,count:1},i);let o=new Cn(r,i.mapping,i.wrapS,i.wrapT,i.magFilter,i.minFilter,i.format,i.type,i.anisotropy,i.colorSpace);o.flipY=!1,o.generateMipmaps=i.generateMipmaps,o.internalFormat=i.internalFormat,this.textures=[];let s=i.count;for(let a=0;a<s;a++)this.textures[a]=o.clone(),this.textures[a].isRenderTargetTexture=!0;this.depthBuffer=i.depthBuffer,this.stencilBuffer=i.stencilBuffer,this.resolveDepthBuffer=i.resolveDepthBuffer,this.resolveStencilBuffer=i.resolveStencilBuffer,this.depthTexture=i.depthTexture,this.samples=i.samples}get texture(){return this.textures[0]}set texture(e){this.textures[0]=e}setSize(e,t,i=1){if(this.width!==e||this.height!==t||this.depth!==i){this.width=e,this.height=t,this.depth=i;for(let r=0,o=this.textures.length;r<o;r++)this.textures[r].image.width=e,this.textures[r].image.height=t,this.textures[r].image.depth=i;this.dispose()}this.viewport.set(0,0,e,t),this.scissor.set(0,0,e,t)}clone(){return new this.constructor().copy(this)}copy(e){this.width=e.width,this.height=e.height,this.depth=e.depth,this.scissor.copy(e.scissor),this.scissorTest=e.scissorTest,this.viewport.copy(e.viewport),this.textures.length=0;for(let i=0,r=e.textures.length;i<r;i++)this.textures[i]=e.textures[i].clone(),this.textures[i].isRenderTargetTexture=!0;let t=Object.assign({},e.texture.image);return this.texture.source=new Nl(t),this.depthBuffer=e.depthBuffer,this.stencilBuffer=e.stencilBuffer,this.resolveDepthBuffer=e.resolveDepthBuffer,this.resolveStencilBuffer=e.resolveStencilBuffer,e.depthTexture!==null&&(this.depthTexture=e.depthTexture.clone()),this.samples=e.samples,this}dispose(){this.dispatchEvent({type:"dispose"})}},Ui=class extends Rp{constructor(e=1,t=1,i={}){super(e,t,i),this.isWebGLRenderTarget=!0}},Pl=class extends Cn{constructor(e=null,t=1,i=1,r=1){super(null),this.isDataArrayTexture=!0,this.image={data:e,width:t,height:i,depth:r},this.magFilter=On,this.minFilter=On,this.wrapR=Gr,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1,this.layerUpdates=new Set}addLayerUpdate(e){this.layerUpdates.add(e)}clearLayerUpdates(){this.layerUpdates.clear()}};var Np=class extends Cn{constructor(e=null,t=1,i=1,r=1){super(null),this.isData3DTexture=!0,this.image={data:e,width:t,height:i,depth:r},this.magFilter=On,this.minFilter=On,this.wrapR=Gr,this.generateMipmaps=!1,this.flipY=!1,this.unpackAlignment=1}};var sr=class{constructor(e=0,t=0,i=0,r=1){this.isQuaternion=!0,this._x=e,this._y=t,this._z=i,this._w=r}static slerpFlat(e,t,i,r,o,s,a){let c=i[r+0],l=i[r+1],u=i[r+2],f=i[r+3],h=o[s+0],p=o[s+1],v=o[s+2],E=o[s+3];if(a===0){e[t+0]=c,e[t+1]=l,e[t+2]=u,e[t+3]=f;return}if(a===1){e[t+0]=h,e[t+1]=p,e[t+2]=v,e[t+3]=E;return}if(f!==E||c!==h||l!==p||u!==v){let m=1-a,g=c*h+l*p+u*v+f*E,C=g>=0?1:-1,M=1-g*g;if(M>Number.EPSILON){let B=Math.sqrt(M),N=Math.atan2(B,g*C);m=Math.sin(m*N)/B,a=Math.sin(a*N)/B}let I=a*C;if(c=c*m+h*I,l=l*m+p*I,u=u*m+v*I,f=f*m+E*I,m===1-a){let B=1/Math.sqrt(c*c+l*l+u*u+f*f);c*=B,l*=B,u*=B,f*=B}}e[t]=c,e[t+1]=l,e[t+2]=u,e[t+3]=f}static multiplyQuaternionsFlat(e,t,i,r,o,s){let a=i[r],c=i[r+1],l=i[r+2],u=i[r+3],f=o[s],h=o[s+1],p=o[s+2],v=o[s+3];return e[t]=a*v+u*f+c*p-l*h,e[t+1]=c*v+u*h+l*f-a*p,e[t+2]=l*v+u*p+a*h-c*f,e[t+3]=u*v-a*f-c*h-l*p,e}get x(){return this._x}set x(e){this._x=e,this._onChangeCallback()}get y(){return this._y}set y(e){this._y=e,this._onChangeCallback()}get z(){return this._z}set z(e){this._z=e,this._onChangeCallback()}get w(){return this._w}set w(e){this._w=e,this._onChangeCallback()}set(e,t,i,r){return this._x=e,this._y=t,this._z=i,this._w=r,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._w)}copy(e){return this._x=e.x,this._y=e.y,this._z=e.z,this._w=e.w,this._onChangeCallback(),this}setFromEuler(e,t=!0){let i=e._x,r=e._y,o=e._z,s=e._order,a=Math.cos,c=Math.sin,l=a(i/2),u=a(r/2),f=a(o/2),h=c(i/2),p=c(r/2),v=c(o/2);switch(s){case"XYZ":this._x=h*u*f+l*p*v,this._y=l*p*f-h*u*v,this._z=l*u*v+h*p*f,this._w=l*u*f-h*p*v;break;case"YXZ":this._x=h*u*f+l*p*v,this._y=l*p*f-h*u*v,this._z=l*u*v-h*p*f,this._w=l*u*f+h*p*v;break;case"ZXY":this._x=h*u*f-l*p*v,this._y=l*p*f+h*u*v,this._z=l*u*v+h*p*f,this._w=l*u*f-h*p*v;break;case"ZYX":this._x=h*u*f-l*p*v,this._y=l*p*f+h*u*v,this._z=l*u*v-h*p*f,this._w=l*u*f+h*p*v;break;case"YZX":this._x=h*u*f+l*p*v,this._y=l*p*f+h*u*v,this._z=l*u*v-h*p*f,this._w=l*u*f-h*p*v;break;case"XZY":this._x=h*u*f-l*p*v,this._y=l*p*f-h*u*v,this._z=l*u*v+h*p*f,this._w=l*u*f+h*p*v;break;default:console.warn("THREE.Quaternion: .setFromEuler() encountered an unknown order: "+s)}return t===!0&&this._onChangeCallback(),this}setFromAxisAngle(e,t){let i=t/2,r=Math.sin(i);return this._x=e.x*r,this._y=e.y*r,this._z=e.z*r,this._w=Math.cos(i),this._onChangeCallback(),this}setFromRotationMatrix(e){let t=e.elements,i=t[0],r=t[4],o=t[8],s=t[1],a=t[5],c=t[9],l=t[2],u=t[6],f=t[10],h=i+a+f;if(h>0){let p=.5/Math.sqrt(h+1);this._w=.25/p,this._x=(u-c)*p,this._y=(o-l)*p,this._z=(s-r)*p}else if(i>a&&i>f){let p=2*Math.sqrt(1+i-a-f);this._w=(u-c)/p,this._x=.25*p,this._y=(r+s)/p,this._z=(o+l)/p}else if(a>f){let p=2*Math.sqrt(1+a-i-f);this._w=(o-l)/p,this._x=(r+s)/p,this._y=.25*p,this._z=(c+u)/p}else{let p=2*Math.sqrt(1+f-i-a);this._w=(s-r)/p,this._x=(o+l)/p,this._y=(c+u)/p,this._z=.25*p}return this._onChangeCallback(),this}setFromUnitVectors(e,t){let i=e.dot(t)+1;return i<Number.EPSILON?(i=0,Math.abs(e.x)>Math.abs(e.z)?(this._x=-e.y,this._y=e.x,this._z=0,this._w=i):(this._x=0,this._y=-e.z,this._z=e.y,this._w=i)):(this._x=e.y*t.z-e.z*t.y,this._y=e.z*t.x-e.x*t.z,this._z=e.x*t.y-e.y*t.x,this._w=i),this.normalize()}angleTo(e){return 2*Math.acos(Math.abs(un(this.dot(e),-1,1)))}rotateTowards(e,t){let i=this.angleTo(e);if(i===0)return this;let r=Math.min(1,t/i);return this.slerp(e,r),this}identity(){return this.set(0,0,0,1)}invert(){return this.conjugate()}conjugate(){return this._x*=-1,this._y*=-1,this._z*=-1,this._onChangeCallback(),this}dot(e){return this._x*e._x+this._y*e._y+this._z*e._z+this._w*e._w}lengthSq(){return this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w}length(){return Math.sqrt(this._x*this._x+this._y*this._y+this._z*this._z+this._w*this._w)}normalize(){let e=this.length();return e===0?(this._x=0,this._y=0,this._z=0,this._w=1):(e=1/e,this._x=this._x*e,this._y=this._y*e,this._z=this._z*e,this._w=this._w*e),this._onChangeCallback(),this}multiply(e){return this.multiplyQuaternions(this,e)}premultiply(e){return this.multiplyQuaternions(e,this)}multiplyQuaternions(e,t){let i=e._x,r=e._y,o=e._z,s=e._w,a=t._x,c=t._y,l=t._z,u=t._w;return this._x=i*u+s*a+r*l-o*c,this._y=r*u+s*c+o*a-i*l,this._z=o*u+s*l+i*c-r*a,this._w=s*u-i*a-r*c-o*l,this._onChangeCallback(),this}slerp(e,t){if(t===0)return this;if(t===1)return this.copy(e);let i=this._x,r=this._y,o=this._z,s=this._w,a=s*e._w+i*e._x+r*e._y+o*e._z;if(a<0?(this._w=-e._w,this._x=-e._x,this._y=-e._y,this._z=-e._z,a=-a):this.copy(e),a>=1)return this._w=s,this._x=i,this._y=r,this._z=o,this;let c=1-a*a;if(c<=Number.EPSILON){let p=1-t;return this._w=p*s+t*this._w,this._x=p*i+t*this._x,this._y=p*r+t*this._y,this._z=p*o+t*this._z,this.normalize(),this}let l=Math.sqrt(c),u=Math.atan2(l,a),f=Math.sin((1-t)*u)/l,h=Math.sin(t*u)/l;return this._w=s*f+this._w*h,this._x=i*f+this._x*h,this._y=r*f+this._y*h,this._z=o*f+this._z*h,this._onChangeCallback(),this}slerpQuaternions(e,t,i){return this.copy(e).slerp(t,i)}random(){let e=2*Math.PI*Math.random(),t=2*Math.PI*Math.random(),i=Math.random(),r=Math.sqrt(1-i),o=Math.sqrt(i);return this.set(r*Math.sin(e),r*Math.cos(e),o*Math.sin(t),o*Math.cos(t))}equals(e){return e._x===this._x&&e._y===this._y&&e._z===this._z&&e._w===this._w}fromArray(e,t=0){return this._x=e[t],this._y=e[t+1],this._z=e[t+2],this._w=e[t+3],this._onChangeCallback(),this}toArray(e=[],t=0){return e[t]=this._x,e[t+1]=this._y,e[t+2]=this._z,e[t+3]=this._w,e}fromBufferAttribute(e,t){return this._x=e.getX(t),this._y=e.getY(t),this._z=e.getZ(t),this._w=e.getW(t),this._onChangeCallback(),this}toJSON(){return this.toArray()}_onChange(e){return this._onChangeCallback=e,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._w}},k=class n{constructor(e=0,t=0,i=0){n.prototype.isVector3=!0,this.x=e,this.y=t,this.z=i}set(e,t,i){return i===void 0&&(i=this.z),this.x=e,this.y=t,this.z=i,this}setScalar(e){return this.x=e,this.y=e,this.z=e,this}setX(e){return this.x=e,this}setY(e){return this.y=e,this}setZ(e){return this.z=e,this}setComponent(e,t){switch(e){case 0:this.x=t;break;case 1:this.y=t;break;case 2:this.z=t;break;default:throw new Error("index is out of range: "+e)}return this}getComponent(e){switch(e){case 0:return this.x;case 1:return this.y;case 2:return this.z;default:throw new Error("index is out of range: "+e)}}clone(){return new this.constructor(this.x,this.y,this.z)}copy(e){return this.x=e.x,this.y=e.y,this.z=e.z,this}add(e){return this.x+=e.x,this.y+=e.y,this.z+=e.z,this}addScalar(e){return this.x+=e,this.y+=e,this.z+=e,this}addVectors(e,t){return this.x=e.x+t.x,this.y=e.y+t.y,this.z=e.z+t.z,this}addScaledVector(e,t){return this.x+=e.x*t,this.y+=e.y*t,this.z+=e.z*t,this}sub(e){return this.x-=e.x,this.y-=e.y,this.z-=e.z,this}subScalar(e){return this.x-=e,this.y-=e,this.z-=e,this}subVectors(e,t){return this.x=e.x-t.x,this.y=e.y-t.y,this.z=e.z-t.z,this}multiply(e){return this.x*=e.x,this.y*=e.y,this.z*=e.z,this}multiplyScalar(e){return this.x*=e,this.y*=e,this.z*=e,this}multiplyVectors(e,t){return this.x=e.x*t.x,this.y=e.y*t.y,this.z=e.z*t.z,this}applyEuler(e){return this.applyQuaternion(Z_.setFromEuler(e))}applyAxisAngle(e,t){return this.applyQuaternion(Z_.setFromAxisAngle(e,t))}applyMatrix3(e){let t=this.x,i=this.y,r=this.z,o=e.elements;return this.x=o[0]*t+o[3]*i+o[6]*r,this.y=o[1]*t+o[4]*i+o[7]*r,this.z=o[2]*t+o[5]*i+o[8]*r,this}applyNormalMatrix(e){return this.applyMatrix3(e).normalize()}applyMatrix4(e){let t=this.x,i=this.y,r=this.z,o=e.elements,s=1/(o[3]*t+o[7]*i+o[11]*r+o[15]);return this.x=(o[0]*t+o[4]*i+o[8]*r+o[12])*s,this.y=(o[1]*t+o[5]*i+o[9]*r+o[13])*s,this.z=(o[2]*t+o[6]*i+o[10]*r+o[14])*s,this}applyQuaternion(e){let t=this.x,i=this.y,r=this.z,o=e.x,s=e.y,a=e.z,c=e.w,l=2*(s*r-a*i),u=2*(a*t-o*r),f=2*(o*i-s*t);return this.x=t+c*l+s*f-a*u,this.y=i+c*u+a*l-o*f,this.z=r+c*f+o*u-s*l,this}project(e){return this.applyMatrix4(e.matrixWorldInverse).applyMatrix4(e.projectionMatrix)}unproject(e){return this.applyMatrix4(e.projectionMatrixInverse).applyMatrix4(e.matrixWorld)}transformDirection(e){let t=this.x,i=this.y,r=this.z,o=e.elements;return this.x=o[0]*t+o[4]*i+o[8]*r,this.y=o[1]*t+o[5]*i+o[9]*r,this.z=o[2]*t+o[6]*i+o[10]*r,this.normalize()}divide(e){return this.x/=e.x,this.y/=e.y,this.z/=e.z,this}divideScalar(e){return this.multiplyScalar(1/e)}min(e){return this.x=Math.min(this.x,e.x),this.y=Math.min(this.y,e.y),this.z=Math.min(this.z,e.z),this}max(e){return this.x=Math.max(this.x,e.x),this.y=Math.max(this.y,e.y),this.z=Math.max(this.z,e.z),this}clamp(e,t){return this.x=Math.max(e.x,Math.min(t.x,this.x)),this.y=Math.max(e.y,Math.min(t.y,this.y)),this.z=Math.max(e.z,Math.min(t.z,this.z)),this}clampScalar(e,t){return this.x=Math.max(e,Math.min(t,this.x)),this.y=Math.max(e,Math.min(t,this.y)),this.z=Math.max(e,Math.min(t,this.z)),this}clampLength(e,t){let i=this.length();return this.divideScalar(i||1).multiplyScalar(Math.max(e,Math.min(t,i)))}floor(){return this.x=Math.floor(this.x),this.y=Math.floor(this.y),this.z=Math.floor(this.z),this}ceil(){return this.x=Math.ceil(this.x),this.y=Math.ceil(this.y),this.z=Math.ceil(this.z),this}round(){return this.x=Math.round(this.x),this.y=Math.round(this.y),this.z=Math.round(this.z),this}roundToZero(){return this.x=Math.trunc(this.x),this.y=Math.trunc(this.y),this.z=Math.trunc(this.z),this}negate(){return this.x=-this.x,this.y=-this.y,this.z=-this.z,this}dot(e){return this.x*e.x+this.y*e.y+this.z*e.z}lengthSq(){return this.x*this.x+this.y*this.y+this.z*this.z}length(){return Math.sqrt(this.x*this.x+this.y*this.y+this.z*this.z)}manhattanLength(){return Math.abs(this.x)+Math.abs(this.y)+Math.abs(this.z)}normalize(){return this.divideScalar(this.length()||1)}setLength(e){return this.normalize().multiplyScalar(e)}lerp(e,t){return this.x+=(e.x-this.x)*t,this.y+=(e.y-this.y)*t,this.z+=(e.z-this.z)*t,this}lerpVectors(e,t,i){return this.x=e.x+(t.x-e.x)*i,this.y=e.y+(t.y-e.y)*i,this.z=e.z+(t.z-e.z)*i,this}cross(e){return this.crossVectors(this,e)}crossVectors(e,t){let i=e.x,r=e.y,o=e.z,s=t.x,a=t.y,c=t.z;return this.x=r*c-o*a,this.y=o*s-i*c,this.z=i*a-r*s,this}projectOnVector(e){let t=e.lengthSq();if(t===0)return this.set(0,0,0);let i=e.dot(this)/t;return this.copy(e).multiplyScalar(i)}projectOnPlane(e){return yh.copy(this).projectOnVector(e),this.sub(yh)}reflect(e){return this.sub(yh.copy(e).multiplyScalar(2*this.dot(e)))}angleTo(e){let t=Math.sqrt(this.lengthSq()*e.lengthSq());if(t===0)return Math.PI/2;let i=this.dot(e)/t;return Math.acos(un(i,-1,1))}distanceTo(e){return Math.sqrt(this.distanceToSquared(e))}distanceToSquared(e){let t=this.x-e.x,i=this.y-e.y,r=this.z-e.z;return t*t+i*i+r*r}manhattanDistanceTo(e){return Math.abs(this.x-e.x)+Math.abs(this.y-e.y)+Math.abs(this.z-e.z)}setFromSpherical(e){return this.setFromSphericalCoords(e.radius,e.phi,e.theta)}setFromSphericalCoords(e,t,i){let r=Math.sin(t)*e;return this.x=r*Math.sin(i),this.y=Math.cos(t)*e,this.z=r*Math.cos(i),this}setFromCylindrical(e){return this.setFromCylindricalCoords(e.radius,e.theta,e.y)}setFromCylindricalCoords(e,t,i){return this.x=e*Math.sin(t),this.y=i,this.z=e*Math.cos(t),this}setFromMatrixPosition(e){let t=e.elements;return this.x=t[12],this.y=t[13],this.z=t[14],this}setFromMatrixScale(e){let t=this.setFromMatrixColumn(e,0).length(),i=this.setFromMatrixColumn(e,1).length(),r=this.setFromMatrixColumn(e,2).length();return this.x=t,this.y=i,this.z=r,this}setFromMatrixColumn(e,t){return this.fromArray(e.elements,t*4)}setFromMatrix3Column(e,t){return this.fromArray(e.elements,t*3)}setFromEuler(e){return this.x=e._x,this.y=e._y,this.z=e._z,this}setFromColor(e){return this.x=e.r,this.y=e.g,this.z=e.b,this}equals(e){return e.x===this.x&&e.y===this.y&&e.z===this.z}fromArray(e,t=0){return this.x=e[t],this.y=e[t+1],this.z=e[t+2],this}toArray(e=[],t=0){return e[t]=this.x,e[t+1]=this.y,e[t+2]=this.z,e}fromBufferAttribute(e,t){return this.x=e.getX(t),this.y=e.getY(t),this.z=e.getZ(t),this}random(){return this.x=Math.random(),this.y=Math.random(),this.z=Math.random(),this}randomDirection(){let e=Math.random()*Math.PI*2,t=Math.random()*2-1,i=Math.sqrt(1-t*t);return this.x=i*Math.cos(e),this.y=t,this.z=i*Math.sin(e),this}*[Symbol.iterator](){yield this.x,yield this.y,yield this.z}},yh=new k,Z_=new sr,$r=class{constructor(e=new k(1/0,1/0,1/0),t=new k(-1/0,-1/0,-1/0)){this.isBox3=!0,this.min=e,this.max=t}set(e,t){return this.min.copy(e),this.max.copy(t),this}setFromArray(e){this.makeEmpty();for(let t=0,i=e.length;t<i;t+=3)this.expandByPoint($n.fromArray(e,t));return this}setFromBufferAttribute(e){this.makeEmpty();for(let t=0,i=e.count;t<i;t++)this.expandByPoint($n.fromBufferAttribute(e,t));return this}setFromPoints(e){this.makeEmpty();for(let t=0,i=e.length;t<i;t++)this.expandByPoint(e[t]);return this}setFromCenterAndSize(e,t){let i=$n.copy(t).multiplyScalar(.5);return this.min.copy(e).sub(i),this.max.copy(e).add(i),this}setFromObject(e,t=!1){return this.makeEmpty(),this.expandByObject(e,t)}clone(){return new this.constructor().copy(this)}copy(e){return this.min.copy(e.min),this.max.copy(e.max),this}makeEmpty(){return this.min.x=this.min.y=this.min.z=1/0,this.max.x=this.max.y=this.max.z=-1/0,this}isEmpty(){return this.max.x<this.min.x||this.max.y<this.min.y||this.max.z<this.min.z}getCenter(e){return this.isEmpty()?e.set(0,0,0):e.addVectors(this.min,this.max).multiplyScalar(.5)}getSize(e){return this.isEmpty()?e.set(0,0,0):e.subVectors(this.max,this.min)}expandByPoint(e){return this.min.min(e),this.max.max(e),this}expandByVector(e){return this.min.sub(e),this.max.add(e),this}expandByScalar(e){return this.min.addScalar(-e),this.max.addScalar(e),this}expandByObject(e,t=!1){e.updateWorldMatrix(!1,!1);let i=e.geometry;if(i!==void 0){let o=i.getAttribute("position");if(t===!0&&o!==void 0&&e.isInstancedMesh!==!0)for(let s=0,a=o.count;s<a;s++)e.isMesh===!0?e.getVertexPosition(s,$n):$n.fromBufferAttribute(o,s),$n.applyMatrix4(e.matrixWorld),this.expandByPoint($n);else e.boundingBox!==void 0?(e.boundingBox===null&&e.computeBoundingBox(),el.copy(e.boundingBox)):(i.boundingBox===null&&i.computeBoundingBox(),el.copy(i.boundingBox)),el.applyMatrix4(e.matrixWorld),this.union(el)}let r=e.children;for(let o=0,s=r.length;o<s;o++)this.expandByObject(r[o],t);return this}containsPoint(e){return e.x>=this.min.x&&e.x<=this.max.x&&e.y>=this.min.y&&e.y<=this.max.y&&e.z>=this.min.z&&e.z<=this.max.z}containsBox(e){return this.min.x<=e.min.x&&e.max.x<=this.max.x&&this.min.y<=e.min.y&&e.max.y<=this.max.y&&this.min.z<=e.min.z&&e.max.z<=this.max.z}getParameter(e,t){return t.set((e.x-this.min.x)/(this.max.x-this.min.x),(e.y-this.min.y)/(this.max.y-this.min.y),(e.z-this.min.z)/(this.max.z-this.min.z))}intersectsBox(e){return e.max.x>=this.min.x&&e.min.x<=this.max.x&&e.max.y>=this.min.y&&e.min.y<=this.max.y&&e.max.z>=this.min.z&&e.min.z<=this.max.z}intersectsSphere(e){return this.clampPoint(e.center,$n),$n.distanceToSquared(e.center)<=e.radius*e.radius}intersectsPlane(e){let t,i;return e.normal.x>0?(t=e.normal.x*this.min.x,i=e.normal.x*this.max.x):(t=e.normal.x*this.max.x,i=e.normal.x*this.min.x),e.normal.y>0?(t+=e.normal.y*this.min.y,i+=e.normal.y*this.max.y):(t+=e.normal.y*this.max.y,i+=e.normal.y*this.min.y),e.normal.z>0?(t+=e.normal.z*this.min.z,i+=e.normal.z*this.max.z):(t+=e.normal.z*this.max.z,i+=e.normal.z*this.min.z),t<=-e.constant&&i>=-e.constant}intersectsTriangle(e){if(this.isEmpty())return!1;this.getCenter(Ks),tl.subVectors(this.max,Ks),ko.subVectors(e.a,Ks),Fo.subVectors(e.b,Ks),Uo.subVectors(e.c,Ks),Xi.subVectors(Fo,ko),Yi.subVectors(Uo,Fo),Pr.subVectors(ko,Uo);let t=[0,-Xi.z,Xi.y,0,-Yi.z,Yi.y,0,-Pr.z,Pr.y,Xi.z,0,-Xi.x,Yi.z,0,-Yi.x,Pr.z,0,-Pr.x,-Xi.y,Xi.x,0,-Yi.y,Yi.x,0,-Pr.y,Pr.x,0];return!_h(t,ko,Fo,Uo,tl)||(t=[1,0,0,0,1,0,0,0,1],!_h(t,ko,Fo,Uo,tl))?!1:(nl.crossVectors(Xi,Yi),t=[nl.x,nl.y,nl.z],_h(t,ko,Fo,Uo,tl))}clampPoint(e,t){return t.copy(e).clamp(this.min,this.max)}distanceToPoint(e){return this.clampPoint(e,$n).distanceTo(e)}getBoundingSphere(e){return this.isEmpty()?e.makeEmpty():(this.getCenter(e.center),e.radius=this.getSize($n).length()*.5),e}intersect(e){return this.min.max(e.min),this.max.min(e.max),this.isEmpty()&&this.makeEmpty(),this}union(e){return this.min.min(e.min),this.max.max(e.max),this}applyMatrix4(e){return this.isEmpty()?this:(Ci[0].set(this.min.x,this.min.y,this.min.z).applyMatrix4(e),Ci[1].set(this.min.x,this.min.y,this.max.z).applyMatrix4(e),Ci[2].set(this.min.x,this.max.y,this.min.z).applyMatrix4(e),Ci[3].set(this.min.x,this.max.y,this.max.z).applyMatrix4(e),Ci[4].set(this.max.x,this.min.y,this.min.z).applyMatrix4(e),Ci[5].set(this.max.x,this.min.y,this.max.z).applyMatrix4(e),Ci[6].set(this.max.x,this.max.y,this.min.z).applyMatrix4(e),Ci[7].set(this.max.x,this.max.y,this.max.z).applyMatrix4(e),this.setFromPoints(Ci),this)}translate(e){return this.min.add(e),this.max.add(e),this}equals(e){return e.min.equals(this.min)&&e.max.equals(this.max)}},Ci=[new k,new k,new k,new k,new k,new k,new k,new k],$n=new k,el=new $r,ko=new k,Fo=new k,Uo=new k,Xi=new k,Yi=new k,Pr=new k,Ks=new k,tl=new k,nl=new k,Lr=new k;function _h(n,e,t,i,r){for(let o=0,s=n.length-3;o<=s;o+=3){Lr.fromArray(n,o);let a=r.x*Math.abs(Lr.x)+r.y*Math.abs(Lr.y)+r.z*Math.abs(Lr.z),c=e.dot(Lr),l=t.dot(Lr),u=i.dot(Lr);if(Math.max(-Math.max(c,l,u),Math.min(c,l,u))>a)return!1}return!0}var jT=new $r,Js=new k,xh=new k,oa=class{constructor(e=new k,t=-1){this.isSphere=!0,this.center=e,this.radius=t}set(e,t){return this.center.copy(e),this.radius=t,this}setFromPoints(e,t){let i=this.center;t!==void 0?i.copy(t):jT.setFromPoints(e).getCenter(i);let r=0;for(let o=0,s=e.length;o<s;o++)r=Math.max(r,i.distanceToSquared(e[o]));return this.radius=Math.sqrt(r),this}copy(e){return this.center.copy(e.center),this.radius=e.radius,this}isEmpty(){return this.radius<0}makeEmpty(){return this.center.set(0,0,0),this.radius=-1,this}containsPoint(e){return e.distanceToSquared(this.center)<=this.radius*this.radius}distanceToPoint(e){return e.distanceTo(this.center)-this.radius}intersectsSphere(e){let t=this.radius+e.radius;return e.center.distanceToSquared(this.center)<=t*t}intersectsBox(e){return e.intersectsSphere(this)}intersectsPlane(e){return Math.abs(e.distanceToPoint(this.center))<=this.radius}clampPoint(e,t){let i=this.center.distanceToSquared(e);return t.copy(e),i>this.radius*this.radius&&(t.sub(this.center).normalize(),t.multiplyScalar(this.radius).add(this.center)),t}getBoundingBox(e){return this.isEmpty()?(e.makeEmpty(),e):(e.set(this.center,this.center),e.expandByScalar(this.radius),e)}applyMatrix4(e){return this.center.applyMatrix4(e),this.radius=this.radius*e.getMaxScaleOnAxis(),this}translate(e){return this.center.add(e),this}expandByPoint(e){if(this.isEmpty())return this.center.copy(e),this.radius=0,this;Js.subVectors(e,this.center);let t=Js.lengthSq();if(t>this.radius*this.radius){let i=Math.sqrt(t),r=(i-this.radius)*.5;this.center.addScaledVector(Js,r/i),this.radius+=r}return this}union(e){return e.isEmpty()?this:this.isEmpty()?(this.copy(e),this):(this.center.equals(e.center)===!0?this.radius=Math.max(this.radius,e.radius):(xh.subVectors(e.center,this.center).setLength(e.radius),this.expandByPoint(Js.copy(e.center).add(xh)),this.expandByPoint(Js.copy(e.center).sub(xh))),this)}equals(e){return e.center.equals(this.center)&&e.radius===this.radius}clone(){return new this.constructor().copy(this)}},Ii=new k,Eh=new k,il=new k,Zi=new k,Sh=new k,rl=new k,bh=new k,Ll=class{constructor(e=new k,t=new k(0,0,-1)){this.origin=e,this.direction=t}set(e,t){return this.origin.copy(e),this.direction.copy(t),this}copy(e){return this.origin.copy(e.origin),this.direction.copy(e.direction),this}at(e,t){return t.copy(this.origin).addScaledVector(this.direction,e)}lookAt(e){return this.direction.copy(e).sub(this.origin).normalize(),this}recast(e){return this.origin.copy(this.at(e,Ii)),this}closestPointToPoint(e,t){t.subVectors(e,this.origin);let i=t.dot(this.direction);return i<0?t.copy(this.origin):t.copy(this.origin).addScaledVector(this.direction,i)}distanceToPoint(e){return Math.sqrt(this.distanceSqToPoint(e))}distanceSqToPoint(e){let t=Ii.subVectors(e,this.origin).dot(this.direction);return t<0?this.origin.distanceToSquared(e):(Ii.copy(this.origin).addScaledVector(this.direction,t),Ii.distanceToSquared(e))}distanceSqToSegment(e,t,i,r){Eh.copy(e).add(t).multiplyScalar(.5),il.copy(t).sub(e).normalize(),Zi.copy(this.origin).sub(Eh);let o=e.distanceTo(t)*.5,s=-this.direction.dot(il),a=Zi.dot(this.direction),c=-Zi.dot(il),l=Zi.lengthSq(),u=Math.abs(1-s*s),f,h,p,v;if(u>0)if(f=s*c-a,h=s*a-c,v=o*u,f>=0)if(h>=-v)if(h<=v){let E=1/u;f*=E,h*=E,p=f*(f+s*h+2*a)+h*(s*f+h+2*c)+l}else h=o,f=Math.max(0,-(s*h+a)),p=-f*f+h*(h+2*c)+l;else h=-o,f=Math.max(0,-(s*h+a)),p=-f*f+h*(h+2*c)+l;else h<=-v?(f=Math.max(0,-(-s*o+a)),h=f>0?-o:Math.min(Math.max(-o,-c),o),p=-f*f+h*(h+2*c)+l):h<=v?(f=0,h=Math.min(Math.max(-o,-c),o),p=h*(h+2*c)+l):(f=Math.max(0,-(s*o+a)),h=f>0?o:Math.min(Math.max(-o,-c),o),p=-f*f+h*(h+2*c)+l);else h=s>0?-o:o,f=Math.max(0,-(s*h+a)),p=-f*f+h*(h+2*c)+l;return i&&i.copy(this.origin).addScaledVector(this.direction,f),r&&r.copy(Eh).addScaledVector(il,h),p}intersectSphere(e,t){Ii.subVectors(e.center,this.origin);let i=Ii.dot(this.direction),r=Ii.dot(Ii)-i*i,o=e.radius*e.radius;if(r>o)return null;let s=Math.sqrt(o-r),a=i-s,c=i+s;return c<0?null:a<0?this.at(c,t):this.at(a,t)}intersectsSphere(e){return this.distanceSqToPoint(e.center)<=e.radius*e.radius}distanceToPlane(e){let t=e.normal.dot(this.direction);if(t===0)return e.distanceToPoint(this.origin)===0?0:null;let i=-(this.origin.dot(e.normal)+e.constant)/t;return i>=0?i:null}intersectPlane(e,t){let i=this.distanceToPlane(e);return i===null?null:this.at(i,t)}intersectsPlane(e){let t=e.distanceToPoint(this.origin);return t===0||e.normal.dot(this.direction)*t<0}intersectBox(e,t){let i,r,o,s,a,c,l=1/this.direction.x,u=1/this.direction.y,f=1/this.direction.z,h=this.origin;return l>=0?(i=(e.min.x-h.x)*l,r=(e.max.x-h.x)*l):(i=(e.max.x-h.x)*l,r=(e.min.x-h.x)*l),u>=0?(o=(e.min.y-h.y)*u,s=(e.max.y-h.y)*u):(o=(e.max.y-h.y)*u,s=(e.min.y-h.y)*u),i>s||o>r||((o>i||isNaN(i))&&(i=o),(s<r||isNaN(r))&&(r=s),f>=0?(a=(e.min.z-h.z)*f,c=(e.max.z-h.z)*f):(a=(e.max.z-h.z)*f,c=(e.min.z-h.z)*f),i>c||a>r)||((a>i||i!==i)&&(i=a),(c<r||r!==r)&&(r=c),r<0)?null:this.at(i>=0?i:r,t)}intersectsBox(e){return this.intersectBox(e,Ii)!==null}intersectTriangle(e,t,i,r,o){Sh.subVectors(t,e),rl.subVectors(i,e),bh.crossVectors(Sh,rl);let s=this.direction.dot(bh),a;if(s>0){if(r)return null;a=1}else if(s<0)a=-1,s=-s;else return null;Zi.subVectors(this.origin,e);let c=a*this.direction.dot(rl.crossVectors(Zi,rl));if(c<0)return null;let l=a*this.direction.dot(Sh.cross(Zi));if(l<0||c+l>s)return null;let u=-a*Zi.dot(bh);return u<0?null:this.at(u/s,o)}applyMatrix4(e){return this.origin.applyMatrix4(e),this.direction.transformDirection(e),this}equals(e){return e.origin.equals(this.origin)&&e.direction.equals(this.direction)}clone(){return new this.constructor().copy(this)}},Dt=class n{constructor(e,t,i,r,o,s,a,c,l,u,f,h,p,v,E,m){n.prototype.isMatrix4=!0,this.elements=[1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1],e!==void 0&&this.set(e,t,i,r,o,s,a,c,l,u,f,h,p,v,E,m)}set(e,t,i,r,o,s,a,c,l,u,f,h,p,v,E,m){let g=this.elements;return g[0]=e,g[4]=t,g[8]=i,g[12]=r,g[1]=o,g[5]=s,g[9]=a,g[13]=c,g[2]=l,g[6]=u,g[10]=f,g[14]=h,g[3]=p,g[7]=v,g[11]=E,g[15]=m,this}identity(){return this.set(1,0,0,0,0,1,0,0,0,0,1,0,0,0,0,1),this}clone(){return new n().fromArray(this.elements)}copy(e){let t=this.elements,i=e.elements;return t[0]=i[0],t[1]=i[1],t[2]=i[2],t[3]=i[3],t[4]=i[4],t[5]=i[5],t[6]=i[6],t[7]=i[7],t[8]=i[8],t[9]=i[9],t[10]=i[10],t[11]=i[11],t[12]=i[12],t[13]=i[13],t[14]=i[14],t[15]=i[15],this}copyPosition(e){let t=this.elements,i=e.elements;return t[12]=i[12],t[13]=i[13],t[14]=i[14],this}setFromMatrix3(e){let t=e.elements;return this.set(t[0],t[3],t[6],0,t[1],t[4],t[7],0,t[2],t[5],t[8],0,0,0,0,1),this}extractBasis(e,t,i){return e.setFromMatrixColumn(this,0),t.setFromMatrixColumn(this,1),i.setFromMatrixColumn(this,2),this}makeBasis(e,t,i){return this.set(e.x,t.x,i.x,0,e.y,t.y,i.y,0,e.z,t.z,i.z,0,0,0,0,1),this}extractRotation(e){let t=this.elements,i=e.elements,r=1/Bo.setFromMatrixColumn(e,0).length(),o=1/Bo.setFromMatrixColumn(e,1).length(),s=1/Bo.setFromMatrixColumn(e,2).length();return t[0]=i[0]*r,t[1]=i[1]*r,t[2]=i[2]*r,t[3]=0,t[4]=i[4]*o,t[5]=i[5]*o,t[6]=i[6]*o,t[7]=0,t[8]=i[8]*s,t[9]=i[9]*s,t[10]=i[10]*s,t[11]=0,t[12]=0,t[13]=0,t[14]=0,t[15]=1,this}makeRotationFromEuler(e){let t=this.elements,i=e.x,r=e.y,o=e.z,s=Math.cos(i),a=Math.sin(i),c=Math.cos(r),l=Math.sin(r),u=Math.cos(o),f=Math.sin(o);if(e.order==="XYZ"){let h=s*u,p=s*f,v=a*u,E=a*f;t[0]=c*u,t[4]=-c*f,t[8]=l,t[1]=p+v*l,t[5]=h-E*l,t[9]=-a*c,t[2]=E-h*l,t[6]=v+p*l,t[10]=s*c}else if(e.order==="YXZ"){let h=c*u,p=c*f,v=l*u,E=l*f;t[0]=h+E*a,t[4]=v*a-p,t[8]=s*l,t[1]=s*f,t[5]=s*u,t[9]=-a,t[2]=p*a-v,t[6]=E+h*a,t[10]=s*c}else if(e.order==="ZXY"){let h=c*u,p=c*f,v=l*u,E=l*f;t[0]=h-E*a,t[4]=-s*f,t[8]=v+p*a,t[1]=p+v*a,t[5]=s*u,t[9]=E-h*a,t[2]=-s*l,t[6]=a,t[10]=s*c}else if(e.order==="ZYX"){let h=s*u,p=s*f,v=a*u,E=a*f;t[0]=c*u,t[4]=v*l-p,t[8]=h*l+E,t[1]=c*f,t[5]=E*l+h,t[9]=p*l-v,t[2]=-l,t[6]=a*c,t[10]=s*c}else if(e.order==="YZX"){let h=s*c,p=s*l,v=a*c,E=a*l;t[0]=c*u,t[4]=E-h*f,t[8]=v*f+p,t[1]=f,t[5]=s*u,t[9]=-a*u,t[2]=-l*u,t[6]=p*f+v,t[10]=h-E*f}else if(e.order==="XZY"){let h=s*c,p=s*l,v=a*c,E=a*l;t[0]=c*u,t[4]=-f,t[8]=l*u,t[1]=h*f+E,t[5]=s*u,t[9]=p*f-v,t[2]=v*f-p,t[6]=a*u,t[10]=E*f+h}return t[3]=0,t[7]=0,t[11]=0,t[12]=0,t[13]=0,t[14]=0,t[15]=1,this}makeRotationFromQuaternion(e){return this.compose(WT,e,$T)}lookAt(e,t,i){let r=this.elements;return Mn.subVectors(e,t),Mn.lengthSq()===0&&(Mn.z=1),Mn.normalize(),Ki.crossVectors(i,Mn),Ki.lengthSq()===0&&(Math.abs(i.z)===1?Mn.x+=1e-4:Mn.z+=1e-4,Mn.normalize(),Ki.crossVectors(i,Mn)),Ki.normalize(),ol.crossVectors(Mn,Ki),r[0]=Ki.x,r[4]=ol.x,r[8]=Mn.x,r[1]=Ki.y,r[5]=ol.y,r[9]=Mn.y,r[2]=Ki.z,r[6]=ol.z,r[10]=Mn.z,this}multiply(e){return this.multiplyMatrices(this,e)}premultiply(e){return this.multiplyMatrices(e,this)}multiplyMatrices(e,t){let i=e.elements,r=t.elements,o=this.elements,s=i[0],a=i[4],c=i[8],l=i[12],u=i[1],f=i[5],h=i[9],p=i[13],v=i[2],E=i[6],m=i[10],g=i[14],C=i[3],M=i[7],I=i[11],B=i[15],N=r[0],A=r[4],H=r[8],se=r[12],y=r[1],S=r[5],W=r[9],z=r[13],$=r[2],ee=r[6],V=r[10],ie=r[14],j=r[3],pe=r[7],me=r[11],be=r[15];return o[0]=s*N+a*y+c*$+l*j,o[4]=s*A+a*S+c*ee+l*pe,o[8]=s*H+a*W+c*V+l*me,o[12]=s*se+a*z+c*ie+l*be,o[1]=u*N+f*y+h*$+p*j,o[5]=u*A+f*S+h*ee+p*pe,o[9]=u*H+f*W+h*V+p*me,o[13]=u*se+f*z+h*ie+p*be,o[2]=v*N+E*y+m*$+g*j,o[6]=v*A+E*S+m*ee+g*pe,o[10]=v*H+E*W+m*V+g*me,o[14]=v*se+E*z+m*ie+g*be,o[3]=C*N+M*y+I*$+B*j,o[7]=C*A+M*S+I*ee+B*pe,o[11]=C*H+M*W+I*V+B*me,o[15]=C*se+M*z+I*ie+B*be,this}multiplyScalar(e){let t=this.elements;return t[0]*=e,t[4]*=e,t[8]*=e,t[12]*=e,t[1]*=e,t[5]*=e,t[9]*=e,t[13]*=e,t[2]*=e,t[6]*=e,t[10]*=e,t[14]*=e,t[3]*=e,t[7]*=e,t[11]*=e,t[15]*=e,this}determinant(){let e=this.elements,t=e[0],i=e[4],r=e[8],o=e[12],s=e[1],a=e[5],c=e[9],l=e[13],u=e[2],f=e[6],h=e[10],p=e[14],v=e[3],E=e[7],m=e[11],g=e[15];return v*(+o*c*f-r*l*f-o*a*h+i*l*h+r*a*p-i*c*p)+E*(+t*c*p-t*l*h+o*s*h-r*s*p+r*l*u-o*c*u)+m*(+t*l*f-t*a*p-o*s*f+i*s*p+o*a*u-i*l*u)+g*(-r*a*u-t*c*f+t*a*h+r*s*f-i*s*h+i*c*u)}transpose(){let e=this.elements,t;return t=e[1],e[1]=e[4],e[4]=t,t=e[2],e[2]=e[8],e[8]=t,t=e[6],e[6]=e[9],e[9]=t,t=e[3],e[3]=e[12],e[12]=t,t=e[7],e[7]=e[13],e[13]=t,t=e[11],e[11]=e[14],e[14]=t,this}setPosition(e,t,i){let r=this.elements;return e.isVector3?(r[12]=e.x,r[13]=e.y,r[14]=e.z):(r[12]=e,r[13]=t,r[14]=i),this}invert(){let e=this.elements,t=e[0],i=e[1],r=e[2],o=e[3],s=e[4],a=e[5],c=e[6],l=e[7],u=e[8],f=e[9],h=e[10],p=e[11],v=e[12],E=e[13],m=e[14],g=e[15],C=f*m*l-E*h*l+E*c*p-a*m*p-f*c*g+a*h*g,M=v*h*l-u*m*l-v*c*p+s*m*p+u*c*g-s*h*g,I=u*E*l-v*f*l+v*a*p-s*E*p-u*a*g+s*f*g,B=v*f*c-u*E*c-v*a*h+s*E*h+u*a*m-s*f*m,N=t*C+i*M+r*I+o*B;if(N===0)return this.set(0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0);let A=1/N;return e[0]=C*A,e[1]=(E*h*o-f*m*o-E*r*p+i*m*p+f*r*g-i*h*g)*A,e[2]=(a*m*o-E*c*o+E*r*l-i*m*l-a*r*g+i*c*g)*A,e[3]=(f*c*o-a*h*o-f*r*l+i*h*l+a*r*p-i*c*p)*A,e[4]=M*A,e[5]=(u*m*o-v*h*o+v*r*p-t*m*p-u*r*g+t*h*g)*A,e[6]=(v*c*o-s*m*o-v*r*l+t*m*l+s*r*g-t*c*g)*A,e[7]=(s*h*o-u*c*o+u*r*l-t*h*l-s*r*p+t*c*p)*A,e[8]=I*A,e[9]=(v*f*o-u*E*o-v*i*p+t*E*p+u*i*g-t*f*g)*A,e[10]=(s*E*o-v*a*o+v*i*l-t*E*l-s*i*g+t*a*g)*A,e[11]=(u*a*o-s*f*o-u*i*l+t*f*l+s*i*p-t*a*p)*A,e[12]=B*A,e[13]=(u*E*r-v*f*r+v*i*h-t*E*h-u*i*m+t*f*m)*A,e[14]=(v*a*r-s*E*r-v*i*c+t*E*c+s*i*m-t*a*m)*A,e[15]=(s*f*r-u*a*r+u*i*c-t*f*c-s*i*h+t*a*h)*A,this}scale(e){let t=this.elements,i=e.x,r=e.y,o=e.z;return t[0]*=i,t[4]*=r,t[8]*=o,t[1]*=i,t[5]*=r,t[9]*=o,t[2]*=i,t[6]*=r,t[10]*=o,t[3]*=i,t[7]*=r,t[11]*=o,this}getMaxScaleOnAxis(){let e=this.elements,t=e[0]*e[0]+e[1]*e[1]+e[2]*e[2],i=e[4]*e[4]+e[5]*e[5]+e[6]*e[6],r=e[8]*e[8]+e[9]*e[9]+e[10]*e[10];return Math.sqrt(Math.max(t,i,r))}makeTranslation(e,t,i){return e.isVector3?this.set(1,0,0,e.x,0,1,0,e.y,0,0,1,e.z,0,0,0,1):this.set(1,0,0,e,0,1,0,t,0,0,1,i,0,0,0,1),this}makeRotationX(e){let t=Math.cos(e),i=Math.sin(e);return this.set(1,0,0,0,0,t,-i,0,0,i,t,0,0,0,0,1),this}makeRotationY(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,0,i,0,0,1,0,0,-i,0,t,0,0,0,0,1),this}makeRotationZ(e){let t=Math.cos(e),i=Math.sin(e);return this.set(t,-i,0,0,i,t,0,0,0,0,1,0,0,0,0,1),this}makeRotationAxis(e,t){let i=Math.cos(t),r=Math.sin(t),o=1-i,s=e.x,a=e.y,c=e.z,l=o*s,u=o*a;return this.set(l*s+i,l*a-r*c,l*c+r*a,0,l*a+r*c,u*a+i,u*c-r*s,0,l*c-r*a,u*c+r*s,o*c*c+i,0,0,0,0,1),this}makeScale(e,t,i){return this.set(e,0,0,0,0,t,0,0,0,0,i,0,0,0,0,1),this}makeShear(e,t,i,r,o,s){return this.set(1,i,o,0,e,1,s,0,t,r,1,0,0,0,0,1),this}compose(e,t,i){let r=this.elements,o=t._x,s=t._y,a=t._z,c=t._w,l=o+o,u=s+s,f=a+a,h=o*l,p=o*u,v=o*f,E=s*u,m=s*f,g=a*f,C=c*l,M=c*u,I=c*f,B=i.x,N=i.y,A=i.z;return r[0]=(1-(E+g))*B,r[1]=(p+I)*B,r[2]=(v-M)*B,r[3]=0,r[4]=(p-I)*N,r[5]=(1-(h+g))*N,r[6]=(m+C)*N,r[7]=0,r[8]=(v+M)*A,r[9]=(m-C)*A,r[10]=(1-(h+E))*A,r[11]=0,r[12]=e.x,r[13]=e.y,r[14]=e.z,r[15]=1,this}decompose(e,t,i){let r=this.elements,o=Bo.set(r[0],r[1],r[2]).length(),s=Bo.set(r[4],r[5],r[6]).length(),a=Bo.set(r[8],r[9],r[10]).length();this.determinant()<0&&(o=-o),e.x=r[12],e.y=r[13],e.z=r[14],qn.copy(this);let l=1/o,u=1/s,f=1/a;return qn.elements[0]*=l,qn.elements[1]*=l,qn.elements[2]*=l,qn.elements[4]*=u,qn.elements[5]*=u,qn.elements[6]*=u,qn.elements[8]*=f,qn.elements[9]*=f,qn.elements[10]*=f,t.setFromRotationMatrix(qn),i.x=o,i.y=s,i.z=a,this}makePerspective(e,t,i,r,o,s,a=Oi){let c=this.elements,l=2*o/(t-e),u=2*o/(i-r),f=(t+e)/(t-e),h=(i+r)/(i-r),p,v;if(a===Oi)p=-(s+o)/(s-o),v=-2*s*o/(s-o);else if(a===Rl)p=-s/(s-o),v=-s*o/(s-o);else throw new Error("THREE.Matrix4.makePerspective(): Invalid coordinate system: "+a);return c[0]=l,c[4]=0,c[8]=f,c[12]=0,c[1]=0,c[5]=u,c[9]=h,c[13]=0,c[2]=0,c[6]=0,c[10]=p,c[14]=v,c[3]=0,c[7]=0,c[11]=-1,c[15]=0,this}makeOrthographic(e,t,i,r,o,s,a=Oi){let c=this.elements,l=1/(t-e),u=1/(i-r),f=1/(s-o),h=(t+e)*l,p=(i+r)*u,v,E;if(a===Oi)v=(s+o)*f,E=-2*f;else if(a===Rl)v=o*f,E=-1*f;else throw new Error("THREE.Matrix4.makeOrthographic(): Invalid coordinate system: "+a);return c[0]=2*l,c[4]=0,c[8]=0,c[12]=-h,c[1]=0,c[5]=2*u,c[9]=0,c[13]=-p,c[2]=0,c[6]=0,c[10]=E,c[14]=-v,c[3]=0,c[7]=0,c[11]=0,c[15]=1,this}equals(e){let t=this.elements,i=e.elements;for(let r=0;r<16;r++)if(t[r]!==i[r])return!1;return!0}fromArray(e,t=0){for(let i=0;i<16;i++)this.elements[i]=e[i+t];return this}toArray(e=[],t=0){let i=this.elements;return e[t]=i[0],e[t+1]=i[1],e[t+2]=i[2],e[t+3]=i[3],e[t+4]=i[4],e[t+5]=i[5],e[t+6]=i[6],e[t+7]=i[7],e[t+8]=i[8],e[t+9]=i[9],e[t+10]=i[10],e[t+11]=i[11],e[t+12]=i[12],e[t+13]=i[13],e[t+14]=i[14],e[t+15]=i[15],e}},Bo=new k,qn=new Dt,WT=new k(0,0,0),$T=new k(1,1,1),Ki=new k,ol=new k,Mn=new k,K_=new Dt,J_=new sr,li=class n{constructor(e=0,t=0,i=0,r=n.DEFAULT_ORDER){this.isEuler=!0,this._x=e,this._y=t,this._z=i,this._order=r}get x(){return this._x}set x(e){this._x=e,this._onChangeCallback()}get y(){return this._y}set y(e){this._y=e,this._onChangeCallback()}get z(){return this._z}set z(e){this._z=e,this._onChangeCallback()}get order(){return this._order}set order(e){this._order=e,this._onChangeCallback()}set(e,t,i,r=this._order){return this._x=e,this._y=t,this._z=i,this._order=r,this._onChangeCallback(),this}clone(){return new this.constructor(this._x,this._y,this._z,this._order)}copy(e){return this._x=e._x,this._y=e._y,this._z=e._z,this._order=e._order,this._onChangeCallback(),this}setFromRotationMatrix(e,t=this._order,i=!0){let r=e.elements,o=r[0],s=r[4],a=r[8],c=r[1],l=r[5],u=r[9],f=r[2],h=r[6],p=r[10];switch(t){case"XYZ":this._y=Math.asin(un(a,-1,1)),Math.abs(a)<.9999999?(this._x=Math.atan2(-u,p),this._z=Math.atan2(-s,o)):(this._x=Math.atan2(h,l),this._z=0);break;case"YXZ":this._x=Math.asin(-un(u,-1,1)),Math.abs(u)<.9999999?(this._y=Math.atan2(a,p),this._z=Math.atan2(c,l)):(this._y=Math.atan2(-f,o),this._z=0);break;case"ZXY":this._x=Math.asin(un(h,-1,1)),Math.abs(h)<.9999999?(this._y=Math.atan2(-f,p),this._z=Math.atan2(-s,l)):(this._y=0,this._z=Math.atan2(c,o));break;case"ZYX":this._y=Math.asin(-un(f,-1,1)),Math.abs(f)<.9999999?(this._x=Math.atan2(h,p),this._z=Math.atan2(c,o)):(this._x=0,this._z=Math.atan2(-s,l));break;case"YZX":this._z=Math.asin(un(c,-1,1)),Math.abs(c)<.9999999?(this._x=Math.atan2(-u,l),this._y=Math.atan2(-f,o)):(this._x=0,this._y=Math.atan2(a,p));break;case"XZY":this._z=Math.asin(-un(s,-1,1)),Math.abs(s)<.9999999?(this._x=Math.atan2(h,l),this._y=Math.atan2(a,o)):(this._x=Math.atan2(-u,p),this._y=0);break;default:console.warn("THREE.Euler: .setFromRotationMatrix() encountered an unknown order: "+t)}return this._order=t,i===!0&&this._onChangeCallback(),this}setFromQuaternion(e,t,i){return K_.makeRotationFromQuaternion(e),this.setFromRotationMatrix(K_,t,i)}setFromVector3(e,t=this._order){return this.set(e.x,e.y,e.z,t)}reorder(e){return J_.setFromEuler(this),this.setFromQuaternion(J_,e)}equals(e){return e._x===this._x&&e._y===this._y&&e._z===this._z&&e._order===this._order}fromArray(e){return this._x=e[0],this._y=e[1],this._z=e[2],e[3]!==void 0&&(this._order=e[3]),this._onChangeCallback(),this}toArray(e=[],t=0){return e[t]=this._x,e[t+1]=this._y,e[t+2]=this._z,e[t+3]=this._order,e}_onChange(e){return this._onChangeCallback=e,this}_onChangeCallback(){}*[Symbol.iterator](){yield this._x,yield this._y,yield this._z,yield this._order}};li.DEFAULT_ORDER="XYZ";var sa=class{constructor(){this.mask=1}set(e){this.mask=(1<<e|0)>>>0}enable(e){this.mask|=1<<e|0}enableAll(){this.mask=-1}toggle(e){this.mask^=1<<e|0}disable(e){this.mask&=~(1<<e|0)}disableAll(){this.mask=0}test(e){return(this.mask&e.mask)!==0}isEnabled(e){return(this.mask&(1<<e|0))!==0}},qT=0,Q_=new k,Ho=new sr,Ai=new Dt,sl=new k,Qs=new k,XT=new k,YT=new sr,e0=new k(1,0,0),t0=new k(0,1,0),n0=new k(0,0,1),i0={type:"added"},ZT={type:"removed"},Vo={type:"childadded",child:null},Mh={type:"childremoved",child:null},pn=class n extends or{constructor(){super(),this.isObject3D=!0,Object.defineProperty(this,"id",{value:qT++}),this.uuid=ua(),this.name="",this.type="Object3D",this.parent=null,this.children=[],this.up=n.DEFAULT_UP.clone();let e=new k,t=new li,i=new sr,r=new k(1,1,1);function o(){i.setFromEuler(t,!1)}function s(){t.setFromQuaternion(i,void 0,!1)}t._onChange(o),i._onChange(s),Object.defineProperties(this,{position:{configurable:!0,enumerable:!0,value:e},rotation:{configurable:!0,enumerable:!0,value:t},quaternion:{configurable:!0,enumerable:!0,value:i},scale:{configurable:!0,enumerable:!0,value:r},modelViewMatrix:{value:new Dt},normalMatrix:{value:new Ge}}),this.matrix=new Dt,this.matrixWorld=new Dt,this.matrixAutoUpdate=n.DEFAULT_MATRIX_AUTO_UPDATE,this.matrixWorldAutoUpdate=n.DEFAULT_MATRIX_WORLD_AUTO_UPDATE,this.matrixWorldNeedsUpdate=!1,this.layers=new sa,this.visible=!0,this.castShadow=!1,this.receiveShadow=!1,this.frustumCulled=!0,this.renderOrder=0,this.animations=[],this.userData={}}onBeforeShadow(){}onAfterShadow(){}onBeforeRender(){}onAfterRender(){}applyMatrix4(e){this.matrixAutoUpdate&&this.updateMatrix(),this.matrix.premultiply(e),this.matrix.decompose(this.position,this.quaternion,this.scale)}applyQuaternion(e){return this.quaternion.premultiply(e),this}setRotationFromAxisAngle(e,t){this.quaternion.setFromAxisAngle(e,t)}setRotationFromEuler(e){this.quaternion.setFromEuler(e,!0)}setRotationFromMatrix(e){this.quaternion.setFromRotationMatrix(e)}setRotationFromQuaternion(e){this.quaternion.copy(e)}rotateOnAxis(e,t){return Ho.setFromAxisAngle(e,t),this.quaternion.multiply(Ho),this}rotateOnWorldAxis(e,t){return Ho.setFromAxisAngle(e,t),this.quaternion.premultiply(Ho),this}rotateX(e){return this.rotateOnAxis(e0,e)}rotateY(e){return this.rotateOnAxis(t0,e)}rotateZ(e){return this.rotateOnAxis(n0,e)}translateOnAxis(e,t){return Q_.copy(e).applyQuaternion(this.quaternion),this.position.add(Q_.multiplyScalar(t)),this}translateX(e){return this.translateOnAxis(e0,e)}translateY(e){return this.translateOnAxis(t0,e)}translateZ(e){return this.translateOnAxis(n0,e)}localToWorld(e){return this.updateWorldMatrix(!0,!1),e.applyMatrix4(this.matrixWorld)}worldToLocal(e){return this.updateWorldMatrix(!0,!1),e.applyMatrix4(Ai.copy(this.matrixWorld).invert())}lookAt(e,t,i){e.isVector3?sl.copy(e):sl.set(e,t,i);let r=this.parent;this.updateWorldMatrix(!0,!1),Qs.setFromMatrixPosition(this.matrixWorld),this.isCamera||this.isLight?Ai.lookAt(Qs,sl,this.up):Ai.lookAt(sl,Qs,this.up),this.quaternion.setFromRotationMatrix(Ai),r&&(Ai.extractRotation(r.matrixWorld),Ho.setFromRotationMatrix(Ai),this.quaternion.premultiply(Ho.invert()))}add(e){if(arguments.length>1){for(let t=0;t<arguments.length;t++)this.add(arguments[t]);return this}return e===this?(console.error("THREE.Object3D.add: object can't be added as a child of itself.",e),this):(e&&e.isObject3D?(e.removeFromParent(),e.parent=this,this.children.push(e),e.dispatchEvent(i0),Vo.child=e,this.dispatchEvent(Vo),Vo.child=null):console.error("THREE.Object3D.add: object not an instance of THREE.Object3D.",e),this)}remove(e){if(arguments.length>1){for(let i=0;i<arguments.length;i++)this.remove(arguments[i]);return this}let t=this.children.indexOf(e);return t!==-1&&(e.parent=null,this.children.splice(t,1),e.dispatchEvent(ZT),Mh.child=e,this.dispatchEvent(Mh),Mh.child=null),this}removeFromParent(){let e=this.parent;return e!==null&&e.remove(this),this}clear(){return this.remove(...this.children)}attach(e){return this.updateWorldMatrix(!0,!1),Ai.copy(this.matrixWorld).invert(),e.parent!==null&&(e.parent.updateWorldMatrix(!0,!1),Ai.multiply(e.parent.matrixWorld)),e.applyMatrix4(Ai),e.removeFromParent(),e.parent=this,this.children.push(e),e.updateWorldMatrix(!1,!0),e.dispatchEvent(i0),Vo.child=e,this.dispatchEvent(Vo),Vo.child=null,this}getObjectById(e){return this.getObjectByProperty("id",e)}getObjectByName(e){return this.getObjectByProperty("name",e)}getObjectByProperty(e,t){if(this[e]===t)return this;for(let i=0,r=this.children.length;i<r;i++){let s=this.children[i].getObjectByProperty(e,t);if(s!==void 0)return s}}getObjectsByProperty(e,t,i=[]){this[e]===t&&i.push(this);let r=this.children;for(let o=0,s=r.length;o<s;o++)r[o].getObjectsByProperty(e,t,i);return i}getWorldPosition(e){return this.updateWorldMatrix(!0,!1),e.setFromMatrixPosition(this.matrixWorld)}getWorldQuaternion(e){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(Qs,e,XT),e}getWorldScale(e){return this.updateWorldMatrix(!0,!1),this.matrixWorld.decompose(Qs,YT,e),e}getWorldDirection(e){this.updateWorldMatrix(!0,!1);let t=this.matrixWorld.elements;return e.set(t[8],t[9],t[10]).normalize()}raycast(){}traverse(e){e(this);let t=this.children;for(let i=0,r=t.length;i<r;i++)t[i].traverse(e)}traverseVisible(e){if(this.visible===!1)return;e(this);let t=this.children;for(let i=0,r=t.length;i<r;i++)t[i].traverseVisible(e)}traverseAncestors(e){let t=this.parent;t!==null&&(e(t),t.traverseAncestors(e))}updateMatrix(){this.matrix.compose(this.position,this.quaternion,this.scale),this.matrixWorldNeedsUpdate=!0}updateMatrixWorld(e){this.matrixAutoUpdate&&this.updateMatrix(),(this.matrixWorldNeedsUpdate||e)&&(this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),this.matrixWorldNeedsUpdate=!1,e=!0);let t=this.children;for(let i=0,r=t.length;i<r;i++)t[i].updateMatrixWorld(e)}updateWorldMatrix(e,t){let i=this.parent;if(e===!0&&i!==null&&i.updateWorldMatrix(!0,!1),this.matrixAutoUpdate&&this.updateMatrix(),this.matrixWorldAutoUpdate===!0&&(this.parent===null?this.matrixWorld.copy(this.matrix):this.matrixWorld.multiplyMatrices(this.parent.matrixWorld,this.matrix)),t===!0){let r=this.children;for(let o=0,s=r.length;o<s;o++)r[o].updateWorldMatrix(!1,!0)}}toJSON(e){let t=e===void 0||typeof e=="string",i={};t&&(e={geometries:{},materials:{},textures:{},images:{},shapes:{},skeletons:{},animations:{},nodes:{}},i.metadata={version:4.6,type:"Object",generator:"Object3D.toJSON"});let r={};r.uuid=this.uuid,r.type=this.type,this.name!==""&&(r.name=this.name),this.castShadow===!0&&(r.castShadow=!0),this.receiveShadow===!0&&(r.receiveShadow=!0),this.visible===!1&&(r.visible=!1),this.frustumCulled===!1&&(r.frustumCulled=!1),this.renderOrder!==0&&(r.renderOrder=this.renderOrder),Object.keys(this.userData).length>0&&(r.userData=this.userData),r.layers=this.layers.mask,r.matrix=this.matrix.toArray(),r.up=this.up.toArray(),this.matrixAutoUpdate===!1&&(r.matrixAutoUpdate=!1),this.isInstancedMesh&&(r.type="InstancedMesh",r.count=this.count,r.instanceMatrix=this.instanceMatrix.toJSON(),this.instanceColor!==null&&(r.instanceColor=this.instanceColor.toJSON())),this.isBatchedMesh&&(r.type="BatchedMesh",r.perObjectFrustumCulled=this.perObjectFrustumCulled,r.sortObjects=this.sortObjects,r.drawRanges=this._drawRanges,r.reservedRanges=this._reservedRanges,r.visibility=this._visibility,r.active=this._active,r.bounds=this._bounds.map(a=>({boxInitialized:a.boxInitialized,boxMin:a.box.min.toArray(),boxMax:a.box.max.toArray(),sphereInitialized:a.sphereInitialized,sphereRadius:a.sphere.radius,sphereCenter:a.sphere.center.toArray()})),r.maxInstanceCount=this._maxInstanceCount,r.maxVertexCount=this._maxVertexCount,r.maxIndexCount=this._maxIndexCount,r.geometryInitialized=this._geometryInitialized,r.geometryCount=this._geometryCount,r.matricesTexture=this._matricesTexture.toJSON(e),this._colorsTexture!==null&&(r.colorsTexture=this._colorsTexture.toJSON(e)),this.boundingSphere!==null&&(r.boundingSphere={center:r.boundingSphere.center.toArray(),radius:r.boundingSphere.radius}),this.boundingBox!==null&&(r.boundingBox={min:r.boundingBox.min.toArray(),max:r.boundingBox.max.toArray()}));function o(a,c){return a[c.uuid]===void 0&&(a[c.uuid]=c.toJSON(e)),c.uuid}if(this.isScene)this.background&&(this.background.isColor?r.background=this.background.toJSON():this.background.isTexture&&(r.background=this.background.toJSON(e).uuid)),this.environment&&this.environment.isTexture&&this.environment.isRenderTargetTexture!==!0&&(r.environment=this.environment.toJSON(e).uuid);else if(this.isMesh||this.isLine||this.isPoints){r.geometry=o(e.geometries,this.geometry);let a=this.geometry.parameters;if(a!==void 0&&a.shapes!==void 0){let c=a.shapes;if(Array.isArray(c))for(let l=0,u=c.length;l<u;l++){let f=c[l];o(e.shapes,f)}else o(e.shapes,c)}}if(this.isSkinnedMesh&&(r.bindMode=this.bindMode,r.bindMatrix=this.bindMatrix.toArray(),this.skeleton!==void 0&&(o(e.skeletons,this.skeleton),r.skeleton=this.skeleton.uuid)),this.material!==void 0)if(Array.isArray(this.material)){let a=[];for(let c=0,l=this.material.length;c<l;c++)a.push(o(e.materials,this.material[c]));r.material=a}else r.material=o(e.materials,this.material);if(this.children.length>0){r.children=[];for(let a=0;a<this.children.length;a++)r.children.push(this.children[a].toJSON(e).object)}if(this.animations.length>0){r.animations=[];for(let a=0;a<this.animations.length;a++){let c=this.animations[a];r.animations.push(o(e.animations,c))}}if(t){let a=s(e.geometries),c=s(e.materials),l=s(e.textures),u=s(e.images),f=s(e.shapes),h=s(e.skeletons),p=s(e.animations),v=s(e.nodes);a.length>0&&(i.geometries=a),c.length>0&&(i.materials=c),l.length>0&&(i.textures=l),u.length>0&&(i.images=u),f.length>0&&(i.shapes=f),h.length>0&&(i.skeletons=h),p.length>0&&(i.animations=p),v.length>0&&(i.nodes=v)}return i.object=r,i;function s(a){let c=[];for(let l in a){let u=a[l];delete u.metadata,c.push(u)}return c}}clone(e){return new this.constructor().copy(this,e)}copy(e,t=!0){if(this.name=e.name,this.up.copy(e.up),this.position.copy(e.position),this.rotation.order=e.rotation.order,this.quaternion.copy(e.quaternion),this.scale.copy(e.scale),this.matrix.copy(e.matrix),this.matrixWorld.copy(e.matrixWorld),this.matrixAutoUpdate=e.matrixAutoUpdate,this.matrixWorldAutoUpdate=e.matrixWorldAutoUpdate,this.matrixWorldNeedsUpdate=e.matrixWorldNeedsUpdate,this.layers.mask=e.layers.mask,this.visible=e.visible,this.castShadow=e.castShadow,this.receiveShadow=e.receiveShadow,this.frustumCulled=e.frustumCulled,this.renderOrder=e.renderOrder,this.animations=e.animations.slice(),this.userData=JSON.parse(JSON.stringify(e.userData)),t===!0)for(let i=0;i<e.children.length;i++){let r=e.children[i];this.add(r.clone())}return this}};pn.DEFAULT_UP=new k(0,1,0);pn.DEFAULT_MATRIX_AUTO_UPDATE=!0;pn.DEFAULT_MATRIX_WORLD_AUTO_UPDATE=!0;var Xn=new k,Di=new k,wh=new k,Ri=new k,zo=new k,Go=new k,r0=new k,Th=new k,Ch=new k,Ih=new k,Ah=new At,Dh=new At,Rh=new At,Vr=class n{constructor(e=new k,t=new k,i=new k){this.a=e,this.b=t,this.c=i}static getNormal(e,t,i,r){r.subVectors(i,t),Xn.subVectors(e,t),r.cross(Xn);let o=r.lengthSq();return o>0?r.multiplyScalar(1/Math.sqrt(o)):r.set(0,0,0)}static getBarycoord(e,t,i,r,o){Xn.subVectors(r,t),Di.subVectors(i,t),wh.subVectors(e,t);let s=Xn.dot(Xn),a=Xn.dot(Di),c=Xn.dot(wh),l=Di.dot(Di),u=Di.dot(wh),f=s*l-a*a;if(f===0)return o.set(0,0,0),null;let h=1/f,p=(l*c-a*u)*h,v=(s*u-a*c)*h;return o.set(1-p-v,v,p)}static containsPoint(e,t,i,r){return this.getBarycoord(e,t,i,r,Ri)===null?!1:Ri.x>=0&&Ri.y>=0&&Ri.x+Ri.y<=1}static getInterpolation(e,t,i,r,o,s,a,c){return this.getBarycoord(e,t,i,r,Ri)===null?(c.x=0,c.y=0,"z"in c&&(c.z=0),"w"in c&&(c.w=0),null):(c.setScalar(0),c.addScaledVector(o,Ri.x),c.addScaledVector(s,Ri.y),c.addScaledVector(a,Ri.z),c)}static getInterpolatedAttribute(e,t,i,r,o,s){return Ah.setScalar(0),Dh.setScalar(0),Rh.setScalar(0),Ah.fromBufferAttribute(e,t),Dh.fromBufferAttribute(e,i),Rh.fromBufferAttribute(e,r),s.setScalar(0),s.addScaledVector(Ah,o.x),s.addScaledVector(Dh,o.y),s.addScaledVector(Rh,o.z),s}static isFrontFacing(e,t,i,r){return Xn.subVectors(i,t),Di.subVectors(e,t),Xn.cross(Di).dot(r)<0}set(e,t,i){return this.a.copy(e),this.b.copy(t),this.c.copy(i),this}setFromPointsAndIndices(e,t,i,r){return this.a.copy(e[t]),this.b.copy(e[i]),this.c.copy(e[r]),this}setFromAttributeAndIndices(e,t,i,r){return this.a.fromBufferAttribute(e,t),this.b.fromBufferAttribute(e,i),this.c.fromBufferAttribute(e,r),this}clone(){return new this.constructor().copy(this)}copy(e){return this.a.copy(e.a),this.b.copy(e.b),this.c.copy(e.c),this}getArea(){return Xn.subVectors(this.c,this.b),Di.subVectors(this.a,this.b),Xn.cross(Di).length()*.5}getMidpoint(e){return e.addVectors(this.a,this.b).add(this.c).multiplyScalar(1/3)}getNormal(e){return n.getNormal(this.a,this.b,this.c,e)}getPlane(e){return e.setFromCoplanarPoints(this.a,this.b,this.c)}getBarycoord(e,t){return n.getBarycoord(e,this.a,this.b,this.c,t)}getInterpolation(e,t,i,r,o){return n.getInterpolation(e,this.a,this.b,this.c,t,i,r,o)}containsPoint(e){return n.containsPoint(e,this.a,this.b,this.c)}isFrontFacing(e){return n.isFrontFacing(this.a,this.b,this.c,e)}intersectsBox(e){return e.intersectsTriangle(this)}closestPointToPoint(e,t){let i=this.a,r=this.b,o=this.c,s,a;zo.subVectors(r,i),Go.subVectors(o,i),Th.subVectors(e,i);let c=zo.dot(Th),l=Go.dot(Th);if(c<=0&&l<=0)return t.copy(i);Ch.subVectors(e,r);let u=zo.dot(Ch),f=Go.dot(Ch);if(u>=0&&f<=u)return t.copy(r);let h=c*f-u*l;if(h<=0&&c>=0&&u<=0)return s=c/(c-u),t.copy(i).addScaledVector(zo,s);Ih.subVectors(e,o);let p=zo.dot(Ih),v=Go.dot(Ih);if(v>=0&&p<=v)return t.copy(o);let E=p*l-c*v;if(E<=0&&l>=0&&v<=0)return a=l/(l-v),t.copy(i).addScaledVector(Go,a);let m=u*v-p*f;if(m<=0&&f-u>=0&&p-v>=0)return r0.subVectors(o,r),a=(f-u)/(f-u+(p-v)),t.copy(r).addScaledVector(r0,a);let g=1/(m+E+h);return s=E*g,a=h*g,t.copy(i).addScaledVector(zo,s).addScaledVector(Go,a)}equals(e){return e.a.equals(this.a)&&e.b.equals(this.b)&&e.c.equals(this.c)}},tx={aliceblue:15792383,antiquewhite:16444375,aqua:65535,aquamarine:8388564,azure:15794175,beige:16119260,bisque:16770244,black:0,blanchedalmond:16772045,blue:255,blueviolet:9055202,brown:10824234,burlywood:14596231,cadetblue:6266528,chartreuse:8388352,chocolate:13789470,coral:16744272,cornflowerblue:6591981,cornsilk:16775388,crimson:14423100,cyan:65535,darkblue:139,darkcyan:35723,darkgoldenrod:12092939,darkgray:11119017,darkgreen:25600,darkgrey:11119017,darkkhaki:12433259,darkmagenta:9109643,darkolivegreen:5597999,darkorange:16747520,darkorchid:10040012,darkred:9109504,darksalmon:15308410,darkseagreen:9419919,darkslateblue:4734347,darkslategray:3100495,darkslategrey:3100495,darkturquoise:52945,darkviolet:9699539,deeppink:16716947,deepskyblue:49151,dimgray:6908265,dimgrey:6908265,dodgerblue:2003199,firebrick:11674146,floralwhite:16775920,forestgreen:2263842,fuchsia:16711935,gainsboro:14474460,ghostwhite:16316671,gold:16766720,goldenrod:14329120,gray:8421504,green:32768,greenyellow:11403055,grey:8421504,honeydew:15794160,hotpink:16738740,indianred:13458524,indigo:4915330,ivory:16777200,khaki:15787660,lavender:15132410,lavenderblush:16773365,lawngreen:8190976,lemonchiffon:16775885,lightblue:11393254,lightcoral:15761536,lightcyan:14745599,lightgoldenrodyellow:16448210,lightgray:13882323,lightgreen:9498256,lightgrey:13882323,lightpink:16758465,lightsalmon:16752762,lightseagreen:2142890,lightskyblue:8900346,lightslategray:7833753,lightslategrey:7833753,lightsteelblue:11584734,lightyellow:16777184,lime:65280,limegreen:3329330,linen:16445670,magenta:16711935,maroon:8388608,mediumaquamarine:6737322,mediumblue:205,mediumorchid:12211667,mediumpurple:9662683,mediumseagreen:3978097,mediumslateblue:8087790,mediumspringgreen:64154,mediumturquoise:4772300,mediumvioletred:13047173,midnightblue:1644912,mintcream:16121850,mistyrose:16770273,moccasin:16770229,navajowhite:16768685,navy:128,oldlace:16643558,olive:8421376,olivedrab:7048739,orange:16753920,orangered:16729344,orchid:14315734,palegoldenrod:15657130,palegreen:10025880,paleturquoise:11529966,palevioletred:14381203,papayawhip:16773077,peachpuff:16767673,peru:13468991,pink:16761035,plum:14524637,powderblue:11591910,purple:8388736,rebeccapurple:6697881,red:16711680,rosybrown:12357519,royalblue:4286945,saddlebrown:9127187,salmon:16416882,sandybrown:16032864,seagreen:3050327,seashell:16774638,sienna:10506797,silver:12632256,skyblue:8900331,slateblue:6970061,slategray:7372944,slategrey:7372944,snow:16775930,springgreen:65407,steelblue:4620980,tan:13808780,teal:32896,thistle:14204888,tomato:16737095,turquoise:4251856,violet:15631086,wheat:16113331,white:16777215,whitesmoke:16119285,yellow:16776960,yellowgreen:10145074},Ji={h:0,s:0,l:0},al={h:0,s:0,l:0};function Nh(n,e,t){return t<0&&(t+=1),t>1&&(t-=1),t<1/6?n+(e-n)*6*t:t<1/2?e:t<2/3?n+(e-n)*6*(2/3-t):n}var Qe=class{constructor(e,t,i){return this.isColor=!0,this.r=1,this.g=1,this.b=1,this.set(e,t,i)}set(e,t,i){if(t===void 0&&i===void 0){let r=e;r&&r.isColor?this.copy(r):typeof r=="number"?this.setHex(r):typeof r=="string"&&this.setStyle(r)}else this.setRGB(e,t,i);return this}setScalar(e){return this.r=e,this.g=e,this.b=e,this}setHex(e,t=Tn){return e=Math.floor(e),this.r=(e>>16&255)/255,this.g=(e>>8&255)/255,this.b=(e&255)/255,lt.toWorkingColorSpace(this,t),this}setRGB(e,t,i,r=lt.workingColorSpace){return this.r=e,this.g=t,this.b=i,lt.toWorkingColorSpace(this,r),this}setHSL(e,t,i,r=lt.workingColorSpace){if(e=kT(e,1),t=un(t,0,1),i=un(i,0,1),t===0)this.r=this.g=this.b=i;else{let o=i<=.5?i*(1+t):i+t-i*t,s=2*i-o;this.r=Nh(s,o,e+1/3),this.g=Nh(s,o,e),this.b=Nh(s,o,e-1/3)}return lt.toWorkingColorSpace(this,r),this}setStyle(e,t=Tn){function i(o){o!==void 0&&parseFloat(o)<1&&console.warn("THREE.Color: Alpha component of "+e+" will be ignored.")}let r;if(r=/^(\w+)\(([^\)]*)\)/.exec(e)){let o,s=r[1],a=r[2];switch(s){case"rgb":case"rgba":if(o=/^\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*(?:,\s*(\d*\.?\d+)\s*)?$/.exec(a))return i(o[4]),this.setRGB(Math.min(255,parseInt(o[1],10))/255,Math.min(255,parseInt(o[2],10))/255,Math.min(255,parseInt(o[3],10))/255,t);if(o=/^\s*(\d+)\%\s*,\s*(\d+)\%\s*,\s*(\d+)\%\s*(?:,\s*(\d*\.?\d+)\s*)?$/.exec(a))return i(o[4]),this.setRGB(Math.min(100,parseInt(o[1],10))/100,Math.min(100,parseInt(o[2],10))/100,Math.min(100,parseInt(o[3],10))/100,t);break;case"hsl":case"hsla":if(o=/^\s*(\d*\.?\d+)\s*,\s*(\d*\.?\d+)\%\s*,\s*(\d*\.?\d+)\%\s*(?:,\s*(\d*\.?\d+)\s*)?$/.exec(a))return i(o[4]),this.setHSL(parseFloat(o[1])/360,parseFloat(o[2])/100,parseFloat(o[3])/100,t);break;default:console.warn("THREE.Color: Unknown color model "+e)}}else if(r=/^\#([A-Fa-f\d]+)$/.exec(e)){let o=r[1],s=o.length;if(s===3)return this.setRGB(parseInt(o.charAt(0),16)/15,parseInt(o.charAt(1),16)/15,parseInt(o.charAt(2),16)/15,t);if(s===6)return this.setHex(parseInt(o,16),t);console.warn("THREE.Color: Invalid hex color "+e)}else if(e&&e.length>0)return this.setColorName(e,t);return this}setColorName(e,t=Tn){let i=tx[e.toLowerCase()];return i!==void 0?this.setHex(i,t):console.warn("THREE.Color: Unknown color "+e),this}clone(){return new this.constructor(this.r,this.g,this.b)}copy(e){return this.r=e.r,this.g=e.g,this.b=e.b,this}copySRGBToLinear(e){return this.r=Ko(e.r),this.g=Ko(e.g),this.b=Ko(e.b),this}copyLinearToSRGB(e){return this.r=gh(e.r),this.g=gh(e.g),this.b=gh(e.b),this}convertSRGBToLinear(){return this.copySRGBToLinear(this),this}convertLinearToSRGB(){return this.copyLinearToSRGB(this),this}getHex(e=Tn){return lt.fromWorkingColorSpace(Zt.copy(this),e),Math.round(un(Zt.r*255,0,255))*65536+Math.round(un(Zt.g*255,0,255))*256+Math.round(un(Zt.b*255,0,255))}getHexString(e=Tn){return("000000"+this.getHex(e).toString(16)).slice(-6)}getHSL(e,t=lt.workingColorSpace){lt.fromWorkingColorSpace(Zt.copy(this),t);let i=Zt.r,r=Zt.g,o=Zt.b,s=Math.max(i,r,o),a=Math.min(i,r,o),c,l,u=(a+s)/2;if(a===s)c=0,l=0;else{let f=s-a;switch(l=u<=.5?f/(s+a):f/(2-s-a),s){case i:c=(r-o)/f+(r<o?6:0);break;case r:c=(o-i)/f+2;break;case o:c=(i-r)/f+4;break}c/=6}return e.h=c,e.s=l,e.l=u,e}getRGB(e,t=lt.workingColorSpace){return lt.fromWorkingColorSpace(Zt.copy(this),t),e.r=Zt.r,e.g=Zt.g,e.b=Zt.b,e}getStyle(e=Tn){lt.fromWorkingColorSpace(Zt.copy(this),e);let t=Zt.r,i=Zt.g,r=Zt.b;return e!==Tn?`color(${e} ${t.toFixed(3)} ${i.toFixed(3)} ${r.toFixed(3)})`:`rgb(${Math.round(t*255)},${Math.round(i*255)},${Math.round(r*255)})`}offsetHSL(e,t,i){return this.getHSL(Ji),this.setHSL(Ji.h+e,Ji.s+t,Ji.l+i)}add(e){return this.r+=e.r,this.g+=e.g,this.b+=e.b,this}addColors(e,t){return this.r=e.r+t.r,this.g=e.g+t.g,this.b=e.b+t.b,this}addScalar(e){return this.r+=e,this.g+=e,this.b+=e,this}sub(e){return this.r=Math.max(0,this.r-e.r),this.g=Math.max(0,this.g-e.g),this.b=Math.max(0,this.b-e.b),this}multiply(e){return this.r*=e.r,this.g*=e.g,this.b*=e.b,this}multiplyScalar(e){return this.r*=e,this.g*=e,this.b*=e,this}lerp(e,t){return this.r+=(e.r-this.r)*t,this.g+=(e.g-this.g)*t,this.b+=(e.b-this.b)*t,this}lerpColors(e,t,i){return this.r=e.r+(t.r-e.r)*i,this.g=e.g+(t.g-e.g)*i,this.b=e.b+(t.b-e.b)*i,this}lerpHSL(e,t){this.getHSL(Ji),e.getHSL(al);let i=ph(Ji.h,al.h,t),r=ph(Ji.s,al.s,t),o=ph(Ji.l,al.l,t);return this.setHSL(i,r,o),this}setFromVector3(e){return this.r=e.x,this.g=e.y,this.b=e.z,this}applyMatrix3(e){let t=this.r,i=this.g,r=this.b,o=e.elements;return this.r=o[0]*t+o[3]*i+o[6]*r,this.g=o[1]*t+o[4]*i+o[7]*r,this.b=o[2]*t+o[5]*i+o[8]*r,this}equals(e){return e.r===this.r&&e.g===this.g&&e.b===this.b}fromArray(e,t=0){return this.r=e[t],this.g=e[t+1],this.b=e[t+2],this}toArray(e=[],t=0){return e[t]=this.r,e[t+1]=this.g,e[t+2]=this.b,e}fromBufferAttribute(e,t){return this.r=e.getX(t),this.g=e.getY(t),this.b=e.getZ(t),this}toJSON(){return this.getHex()}*[Symbol.iterator](){yield this.r,yield this.g,yield this.b}},Zt=new Qe;Qe.NAMES=tx;var KT=0,qr=class extends or{constructor(){super(),this.isMaterial=!0,Object.defineProperty(this,"id",{value:KT++}),this.uuid=ua(),this.name="",this.type="Material",this.blending=Yo,this.side=rr,this.vertexColors=!1,this.opacity=1,this.transparent=!1,this.alphaHash=!1,this.blendSrc=Gh,this.blendDst=jh,this.blendEquation=Hr,this.blendSrcAlpha=null,this.blendDstAlpha=null,this.blendEquationAlpha=null,this.blendColor=new Qe(0,0,0),this.blendAlpha=0,this.depthFunc=Qo,this.depthTest=!0,this.depthWrite=!0,this.stencilWriteMask=255,this.stencilFunc=j_,this.stencilRef=0,this.stencilFuncMask=255,this.stencilFail=Lo,this.stencilZFail=Lo,this.stencilZPass=Lo,this.stencilWrite=!1,this.clippingPlanes=null,this.clipIntersection=!1,this.clipShadows=!1,this.shadowSide=null,this.colorWrite=!0,this.precision=null,this.polygonOffset=!1,this.polygonOffsetFactor=0,this.polygonOffsetUnits=0,this.dithering=!1,this.alphaToCoverage=!1,this.premultipliedAlpha=!1,this.forceSinglePass=!1,this.visible=!0,this.toneMapped=!0,this.userData={},this.version=0,this._alphaTest=0}get alphaTest(){return this._alphaTest}set alphaTest(e){this._alphaTest>0!=e>0&&this.version++,this._alphaTest=e}onBeforeRender(){}onBeforeCompile(){}customProgramCacheKey(){return this.onBeforeCompile.toString()}setValues(e){if(e!==void 0)for(let t in e){let i=e[t];if(i===void 0){console.warn(`THREE.Material: parameter '${t}' has value of undefined.`);continue}let r=this[t];if(r===void 0){console.warn(`THREE.Material: '${t}' is not a property of THREE.${this.type}.`);continue}r&&r.isColor?r.set(i):r&&r.isVector3&&i&&i.isVector3?r.copy(i):this[t]=i}}toJSON(e){let t=e===void 0||typeof e=="string";t&&(e={textures:{},images:{}});let i={metadata:{version:4.6,type:"Material",generator:"Material.toJSON"}};i.uuid=this.uuid,i.type=this.type,this.name!==""&&(i.name=this.name),this.color&&this.color.isColor&&(i.color=this.color.getHex()),this.roughness!==void 0&&(i.roughness=this.roughness),this.metalness!==void 0&&(i.metalness=this.metalness),this.sheen!==void 0&&(i.sheen=this.sheen),this.sheenColor&&this.sheenColor.isColor&&(i.sheenColor=this.sheenColor.getHex()),this.sheenRoughness!==void 0&&(i.sheenRoughness=this.sheenRoughness),this.emissive&&this.emissive.isColor&&(i.emissive=this.emissive.getHex()),this.emissiveIntensity!==void 0&&this.emissiveIntensity!==1&&(i.emissiveIntensity=this.emissiveIntensity),this.specular&&this.specular.isColor&&(i.specular=this.specular.getHex()),this.specularIntensity!==void 0&&(i.specularIntensity=this.specularIntensity),this.specularColor&&this.specularColor.isColor&&(i.specularColor=this.specularColor.getHex()),this.shininess!==void 0&&(i.shininess=this.shininess),this.clearcoat!==void 0&&(i.clearcoat=this.clearcoat),this.clearcoatRoughness!==void 0&&(i.clearcoatRoughness=this.clearcoatRoughness),this.clearcoatMap&&this.clearcoatMap.isTexture&&(i.clearcoatMap=this.clearcoatMap.toJSON(e).uuid),this.clearcoatRoughnessMap&&this.clearcoatRoughnessMap.isTexture&&(i.clearcoatRoughnessMap=this.clearcoatRoughnessMap.toJSON(e).uuid),this.clearcoatNormalMap&&this.clearcoatNormalMap.isTexture&&(i.clearcoatNormalMap=this.clearcoatNormalMap.toJSON(e).uuid,i.clearcoatNormalScale=this.clearcoatNormalScale.toArray()),this.dispersion!==void 0&&(i.dispersion=this.dispersion),this.iridescence!==void 0&&(i.iridescence=this.iridescence),this.iridescenceIOR!==void 0&&(i.iridescenceIOR=this.iridescenceIOR),this.iridescenceThicknessRange!==void 0&&(i.iridescenceThicknessRange=this.iridescenceThicknessRange),this.iridescenceMap&&this.iridescenceMap.isTexture&&(i.iridescenceMap=this.iridescenceMap.toJSON(e).uuid),this.iridescenceThicknessMap&&this.iridescenceThicknessMap.isTexture&&(i.iridescenceThicknessMap=this.iridescenceThicknessMap.toJSON(e).uuid),this.anisotropy!==void 0&&(i.anisotropy=this.anisotropy),this.anisotropyRotation!==void 0&&(i.anisotropyRotation=this.anisotropyRotation),this.anisotropyMap&&this.anisotropyMap.isTexture&&(i.anisotropyMap=this.anisotropyMap.toJSON(e).uuid),this.map&&this.map.isTexture&&(i.map=this.map.toJSON(e).uuid),this.matcap&&this.matcap.isTexture&&(i.matcap=this.matcap.toJSON(e).uuid),this.alphaMap&&this.alphaMap.isTexture&&(i.alphaMap=this.alphaMap.toJSON(e).uuid),this.lightMap&&this.lightMap.isTexture&&(i.lightMap=this.lightMap.toJSON(e).uuid,i.lightMapIntensity=this.lightMapIntensity),this.aoMap&&this.aoMap.isTexture&&(i.aoMap=this.aoMap.toJSON(e).uuid,i.aoMapIntensity=this.aoMapIntensity),this.bumpMap&&this.bumpMap.isTexture&&(i.bumpMap=this.bumpMap.toJSON(e).uuid,i.bumpScale=this.bumpScale),this.normalMap&&this.normalMap.isTexture&&(i.normalMap=this.normalMap.toJSON(e).uuid,i.normalMapType=this.normalMapType,i.normalScale=this.normalScale.toArray()),this.displacementMap&&this.displacementMap.isTexture&&(i.displacementMap=this.displacementMap.toJSON(e).uuid,i.displacementScale=this.displacementScale,i.displacementBias=this.displacementBias),this.roughnessMap&&this.roughnessMap.isTexture&&(i.roughnessMap=this.roughnessMap.toJSON(e).uuid),this.metalnessMap&&this.metalnessMap.isTexture&&(i.metalnessMap=this.metalnessMap.toJSON(e).uuid),this.emissiveMap&&this.emissiveMap.isTexture&&(i.emissiveMap=this.emissiveMap.toJSON(e).uuid),this.specularMap&&this.specularMap.isTexture&&(i.specularMap=this.specularMap.toJSON(e).uuid),this.specularIntensityMap&&this.specularIntensityMap.isTexture&&(i.specularIntensityMap=this.specularIntensityMap.toJSON(e).uuid),this.specularColorMap&&this.specularColorMap.isTexture&&(i.specularColorMap=this.specularColorMap.toJSON(e).uuid),this.envMap&&this.envMap.isTexture&&(i.envMap=this.envMap.toJSON(e).uuid,this.combine!==void 0&&(i.combine=this.combine)),this.envMapRotation!==void 0&&(i.envMapRotation=this.envMapRotation.toArray()),this.envMapIntensity!==void 0&&(i.envMapIntensity=this.envMapIntensity),this.reflectivity!==void 0&&(i.reflectivity=this.reflectivity),this.refractionRatio!==void 0&&(i.refractionRatio=this.refractionRatio),this.gradientMap&&this.gradientMap.isTexture&&(i.gradientMap=this.gradientMap.toJSON(e).uuid),this.transmission!==void 0&&(i.transmission=this.transmission),this.transmissionMap&&this.transmissionMap.isTexture&&(i.transmissionMap=this.transmissionMap.toJSON(e).uuid),this.thickness!==void 0&&(i.thickness=this.thickness),this.thicknessMap&&this.thicknessMap.isTexture&&(i.thicknessMap=this.thicknessMap.toJSON(e).uuid),this.attenuationDistance!==void 0&&this.attenuationDistance!==1/0&&(i.attenuationDistance=this.attenuationDistance),this.attenuationColor!==void 0&&(i.attenuationColor=this.attenuationColor.getHex()),this.size!==void 0&&(i.size=this.size),this.shadowSide!==null&&(i.shadowSide=this.shadowSide),this.sizeAttenuation!==void 0&&(i.sizeAttenuation=this.sizeAttenuation),this.blending!==Yo&&(i.blending=this.blending),this.side!==rr&&(i.side=this.side),this.vertexColors===!0&&(i.vertexColors=!0),this.opacity<1&&(i.opacity=this.opacity),this.transparent===!0&&(i.transparent=!0),this.blendSrc!==Gh&&(i.blendSrc=this.blendSrc),this.blendDst!==jh&&(i.blendDst=this.blendDst),this.blendEquation!==Hr&&(i.blendEquation=this.blendEquation),this.blendSrcAlpha!==null&&(i.blendSrcAlpha=this.blendSrcAlpha),this.blendDstAlpha!==null&&(i.blendDstAlpha=this.blendDstAlpha),this.blendEquationAlpha!==null&&(i.blendEquationAlpha=this.blendEquationAlpha),this.blendColor&&this.blendColor.isColor&&(i.blendColor=this.blendColor.getHex()),this.blendAlpha!==0&&(i.blendAlpha=this.blendAlpha),this.depthFunc!==Qo&&(i.depthFunc=this.depthFunc),this.depthTest===!1&&(i.depthTest=this.depthTest),this.depthWrite===!1&&(i.depthWrite=this.depthWrite),this.colorWrite===!1&&(i.colorWrite=this.colorWrite),this.stencilWriteMask!==255&&(i.stencilWriteMask=this.stencilWriteMask),this.stencilFunc!==j_&&(i.stencilFunc=this.stencilFunc),this.stencilRef!==0&&(i.stencilRef=this.stencilRef),this.stencilFuncMask!==255&&(i.stencilFuncMask=this.stencilFuncMask),this.stencilFail!==Lo&&(i.stencilFail=this.stencilFail),this.stencilZFail!==Lo&&(i.stencilZFail=this.stencilZFail),this.stencilZPass!==Lo&&(i.stencilZPass=this.stencilZPass),this.stencilWrite===!0&&(i.stencilWrite=this.stencilWrite),this.rotation!==void 0&&this.rotation!==0&&(i.rotation=this.rotation),this.polygonOffset===!0&&(i.polygonOffset=!0),this.polygonOffsetFactor!==0&&(i.polygonOffsetFactor=this.polygonOffsetFactor),this.polygonOffsetUnits!==0&&(i.polygonOffsetUnits=this.polygonOffsetUnits),this.linewidth!==void 0&&this.linewidth!==1&&(i.linewidth=this.linewidth),this.dashSize!==void 0&&(i.dashSize=this.dashSize),this.gapSize!==void 0&&(i.gapSize=this.gapSize),this.scale!==void 0&&(i.scale=this.scale),this.dithering===!0&&(i.dithering=!0),this.alphaTest>0&&(i.alphaTest=this.alphaTest),this.alphaHash===!0&&(i.alphaHash=!0),this.alphaToCoverage===!0&&(i.alphaToCoverage=!0),this.premultipliedAlpha===!0&&(i.premultipliedAlpha=!0),this.forceSinglePass===!0&&(i.forceSinglePass=!0),this.wireframe===!0&&(i.wireframe=!0),this.wireframeLinewidth>1&&(i.wireframeLinewidth=this.wireframeLinewidth),this.wireframeLinecap!=="round"&&(i.wireframeLinecap=this.wireframeLinecap),this.wireframeLinejoin!=="round"&&(i.wireframeLinejoin=this.wireframeLinejoin),this.flatShading===!0&&(i.flatShading=!0),this.visible===!1&&(i.visible=!1),this.toneMapped===!1&&(i.toneMapped=!1),this.fog===!1&&(i.fog=!1),Object.keys(this.userData).length>0&&(i.userData=this.userData);function r(o){let s=[];for(let a in o){let c=o[a];delete c.metadata,s.push(c)}return s}if(t){let o=r(e.textures),s=r(e.images);o.length>0&&(i.textures=o),s.length>0&&(i.images=s)}return i}clone(){return new this.constructor().copy(this)}copy(e){this.name=e.name,this.blending=e.blending,this.side=e.side,this.vertexColors=e.vertexColors,this.opacity=e.opacity,this.transparent=e.transparent,this.blendSrc=e.blendSrc,this.blendDst=e.blendDst,this.blendEquation=e.blendEquation,this.blendSrcAlpha=e.blendSrcAlpha,this.blendDstAlpha=e.blendDstAlpha,this.blendEquationAlpha=e.blendEquationAlpha,this.blendColor.copy(e.blendColor),this.blendAlpha=e.blendAlpha,this.depthFunc=e.depthFunc,this.depthTest=e.depthTest,this.depthWrite=e.depthWrite,this.stencilWriteMask=e.stencilWriteMask,this.stencilFunc=e.stencilFunc,this.stencilRef=e.stencilRef,this.stencilFuncMask=e.stencilFuncMask,this.stencilFail=e.stencilFail,this.stencilZFail=e.stencilZFail,this.stencilZPass=e.stencilZPass,this.stencilWrite=e.stencilWrite;let t=e.clippingPlanes,i=null;if(t!==null){let r=t.length;i=new Array(r);for(let o=0;o!==r;++o)i[o]=t[o].clone()}return this.clippingPlanes=i,this.clipIntersection=e.clipIntersection,this.clipShadows=e.clipShadows,this.shadowSide=e.shadowSide,this.colorWrite=e.colorWrite,this.precision=e.precision,this.polygonOffset=e.polygonOffset,this.polygonOffsetFactor=e.polygonOffsetFactor,this.polygonOffsetUnits=e.polygonOffsetUnits,this.dithering=e.dithering,this.alphaTest=e.alphaTest,this.alphaHash=e.alphaHash,this.alphaToCoverage=e.alphaToCoverage,this.premultipliedAlpha=e.premultipliedAlpha,this.forceSinglePass=e.forceSinglePass,this.visible=e.visible,this.toneMapped=e.toneMapped,this.userData=JSON.parse(JSON.stringify(e.userData)),this}dispose(){this.dispatchEvent({type:"dispose"})}set needsUpdate(e){e===!0&&this.version++}onBuild(){console.warn("Material: onBuild() has been removed.")}},Ol=class extends qr{constructor(e){super(),this.isMeshBasicMaterial=!0,this.type="MeshBasicMaterial",this.color=new Qe(16777215),this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.specularMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new li,this.combine=H0,this.reflectivity=1,this.refractionRatio=.98,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.color.copy(e.color),this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.specularMap=e.specularMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.envMapRotation.copy(e.envMapRotation),this.combine=e.combine,this.reflectivity=e.reflectivity,this.refractionRatio=e.refractionRatio,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.fog=e.fog,this}};var kt=new k,cl=new nt,hn=class{constructor(e,t,i=!1){if(Array.isArray(e))throw new TypeError("THREE.BufferAttribute: array should be a Typed Array.");this.isBufferAttribute=!0,this.name="",this.array=e,this.itemSize=t,this.count=e!==void 0?e.length/t:0,this.normalized=i,this.usage=W_,this.updateRanges=[],this.gpuType=Li,this.version=0}onUploadCallback(){}set needsUpdate(e){e===!0&&this.version++}setUsage(e){return this.usage=e,this}addUpdateRange(e,t){this.updateRanges.push({start:e,count:t})}clearUpdateRanges(){this.updateRanges.length=0}copy(e){return this.name=e.name,this.array=new e.array.constructor(e.array),this.itemSize=e.itemSize,this.count=e.count,this.normalized=e.normalized,this.usage=e.usage,this.gpuType=e.gpuType,this}copyAt(e,t,i){e*=this.itemSize,i*=t.itemSize;for(let r=0,o=this.itemSize;r<o;r++)this.array[e+r]=t.array[i+r];return this}copyArray(e){return this.array.set(e),this}applyMatrix3(e){if(this.itemSize===2)for(let t=0,i=this.count;t<i;t++)cl.fromBufferAttribute(this,t),cl.applyMatrix3(e),this.setXY(t,cl.x,cl.y);else if(this.itemSize===3)for(let t=0,i=this.count;t<i;t++)kt.fromBufferAttribute(this,t),kt.applyMatrix3(e),this.setXYZ(t,kt.x,kt.y,kt.z);return this}applyMatrix4(e){for(let t=0,i=this.count;t<i;t++)kt.fromBufferAttribute(this,t),kt.applyMatrix4(e),this.setXYZ(t,kt.x,kt.y,kt.z);return this}applyNormalMatrix(e){for(let t=0,i=this.count;t<i;t++)kt.fromBufferAttribute(this,t),kt.applyNormalMatrix(e),this.setXYZ(t,kt.x,kt.y,kt.z);return this}transformDirection(e){for(let t=0,i=this.count;t<i;t++)kt.fromBufferAttribute(this,t),kt.transformDirection(e),this.setXYZ(t,kt.x,kt.y,kt.z);return this}set(e,t=0){return this.array.set(e,t),this}getComponent(e,t){let i=this.array[e*this.itemSize+t];return this.normalized&&(i=Ys(i,this.array)),i}setComponent(e,t,i){return this.normalized&&(i=ln(i,this.array)),this.array[e*this.itemSize+t]=i,this}getX(e){let t=this.array[e*this.itemSize];return this.normalized&&(t=Ys(t,this.array)),t}setX(e,t){return this.normalized&&(t=ln(t,this.array)),this.array[e*this.itemSize]=t,this}getY(e){let t=this.array[e*this.itemSize+1];return this.normalized&&(t=Ys(t,this.array)),t}setY(e,t){return this.normalized&&(t=ln(t,this.array)),this.array[e*this.itemSize+1]=t,this}getZ(e){let t=this.array[e*this.itemSize+2];return this.normalized&&(t=Ys(t,this.array)),t}setZ(e,t){return this.normalized&&(t=ln(t,this.array)),this.array[e*this.itemSize+2]=t,this}getW(e){let t=this.array[e*this.itemSize+3];return this.normalized&&(t=Ys(t,this.array)),t}setW(e,t){return this.normalized&&(t=ln(t,this.array)),this.array[e*this.itemSize+3]=t,this}setXY(e,t,i){return e*=this.itemSize,this.normalized&&(t=ln(t,this.array),i=ln(i,this.array)),this.array[e+0]=t,this.array[e+1]=i,this}setXYZ(e,t,i,r){return e*=this.itemSize,this.normalized&&(t=ln(t,this.array),i=ln(i,this.array),r=ln(r,this.array)),this.array[e+0]=t,this.array[e+1]=i,this.array[e+2]=r,this}setXYZW(e,t,i,r,o){return e*=this.itemSize,this.normalized&&(t=ln(t,this.array),i=ln(i,this.array),r=ln(r,this.array),o=ln(o,this.array)),this.array[e+0]=t,this.array[e+1]=i,this.array[e+2]=r,this.array[e+3]=o,this}onUpload(e){return this.onUploadCallback=e,this}clone(){return new this.constructor(this.array,this.itemSize).copy(this)}toJSON(){let e={itemSize:this.itemSize,type:this.array.constructor.name,array:Array.from(this.array),normalized:this.normalized};return this.name!==""&&(e.name=this.name),this.usage!==W_&&(e.usage=this.usage),e}};var kl=class extends hn{constructor(e,t,i){super(new Uint16Array(e),t,i)}};var Fl=class extends hn{constructor(e,t,i){super(new Uint32Array(e),t,i)}};var ki=class extends hn{constructor(e,t,i){super(new Float32Array(e),t,i)}},JT=0,Ln=new Dt,Ph=new pn,jo=new k,wn=new $r,ea=new $r,zt=new k,Bi=class n extends or{constructor(){super(),this.isBufferGeometry=!0,Object.defineProperty(this,"id",{value:JT++}),this.uuid=ua(),this.name="",this.type="BufferGeometry",this.index=null,this.attributes={},this.morphAttributes={},this.morphTargetsRelative=!1,this.groups=[],this.boundingBox=null,this.boundingSphere=null,this.drawRange={start:0,count:1/0},this.userData={}}getIndex(){return this.index}setIndex(e){return Array.isArray(e)?this.index=new(ex(e)?Fl:kl)(e,1):this.index=e,this}getAttribute(e){return this.attributes[e]}setAttribute(e,t){return this.attributes[e]=t,this}deleteAttribute(e){return delete this.attributes[e],this}hasAttribute(e){return this.attributes[e]!==void 0}addGroup(e,t,i=0){this.groups.push({start:e,count:t,materialIndex:i})}clearGroups(){this.groups=[]}setDrawRange(e,t){this.drawRange.start=e,this.drawRange.count=t}applyMatrix4(e){let t=this.attributes.position;t!==void 0&&(t.applyMatrix4(e),t.needsUpdate=!0);let i=this.attributes.normal;if(i!==void 0){let o=new Ge().getNormalMatrix(e);i.applyNormalMatrix(o),i.needsUpdate=!0}let r=this.attributes.tangent;return r!==void 0&&(r.transformDirection(e),r.needsUpdate=!0),this.boundingBox!==null&&this.computeBoundingBox(),this.boundingSphere!==null&&this.computeBoundingSphere(),this}applyQuaternion(e){return Ln.makeRotationFromQuaternion(e),this.applyMatrix4(Ln),this}rotateX(e){return Ln.makeRotationX(e),this.applyMatrix4(Ln),this}rotateY(e){return Ln.makeRotationY(e),this.applyMatrix4(Ln),this}rotateZ(e){return Ln.makeRotationZ(e),this.applyMatrix4(Ln),this}translate(e,t,i){return Ln.makeTranslation(e,t,i),this.applyMatrix4(Ln),this}scale(e,t,i){return Ln.makeScale(e,t,i),this.applyMatrix4(Ln),this}lookAt(e){return Ph.lookAt(e),Ph.updateMatrix(),this.applyMatrix4(Ph.matrix),this}center(){return this.computeBoundingBox(),this.boundingBox.getCenter(jo).negate(),this.translate(jo.x,jo.y,jo.z),this}setFromPoints(e){let t=[];for(let i=0,r=e.length;i<r;i++){let o=e[i];t.push(o.x,o.y,o.z||0)}return this.setAttribute("position",new ki(t,3)),this}computeBoundingBox(){this.boundingBox===null&&(this.boundingBox=new $r);let e=this.attributes.position,t=this.morphAttributes.position;if(e&&e.isGLBufferAttribute){console.error("THREE.BufferGeometry.computeBoundingBox(): GLBufferAttribute requires a manual bounding box.",this),this.boundingBox.set(new k(-1/0,-1/0,-1/0),new k(1/0,1/0,1/0));return}if(e!==void 0){if(this.boundingBox.setFromBufferAttribute(e),t)for(let i=0,r=t.length;i<r;i++){let o=t[i];wn.setFromBufferAttribute(o),this.morphTargetsRelative?(zt.addVectors(this.boundingBox.min,wn.min),this.boundingBox.expandByPoint(zt),zt.addVectors(this.boundingBox.max,wn.max),this.boundingBox.expandByPoint(zt)):(this.boundingBox.expandByPoint(wn.min),this.boundingBox.expandByPoint(wn.max))}}else this.boundingBox.makeEmpty();(isNaN(this.boundingBox.min.x)||isNaN(this.boundingBox.min.y)||isNaN(this.boundingBox.min.z))&&console.error('THREE.BufferGeometry.computeBoundingBox(): Computed min/max have NaN values. The "position" attribute is likely to have NaN values.',this)}computeBoundingSphere(){this.boundingSphere===null&&(this.boundingSphere=new oa);let e=this.attributes.position,t=this.morphAttributes.position;if(e&&e.isGLBufferAttribute){console.error("THREE.BufferGeometry.computeBoundingSphere(): GLBufferAttribute requires a manual bounding sphere.",this),this.boundingSphere.set(new k,1/0);return}if(e){let i=this.boundingSphere.center;if(wn.setFromBufferAttribute(e),t)for(let o=0,s=t.length;o<s;o++){let a=t[o];ea.setFromBufferAttribute(a),this.morphTargetsRelative?(zt.addVectors(wn.min,ea.min),wn.expandByPoint(zt),zt.addVectors(wn.max,ea.max),wn.expandByPoint(zt)):(wn.expandByPoint(ea.min),wn.expandByPoint(ea.max))}wn.getCenter(i);let r=0;for(let o=0,s=e.count;o<s;o++)zt.fromBufferAttribute(e,o),r=Math.max(r,i.distanceToSquared(zt));if(t)for(let o=0,s=t.length;o<s;o++){let a=t[o],c=this.morphTargetsRelative;for(let l=0,u=a.count;l<u;l++)zt.fromBufferAttribute(a,l),c&&(jo.fromBufferAttribute(e,l),zt.add(jo)),r=Math.max(r,i.distanceToSquared(zt))}this.boundingSphere.radius=Math.sqrt(r),isNaN(this.boundingSphere.radius)&&console.error('THREE.BufferGeometry.computeBoundingSphere(): Computed radius is NaN. The "position" attribute is likely to have NaN values.',this)}}computeTangents(){let e=this.index,t=this.attributes;if(e===null||t.position===void 0||t.normal===void 0||t.uv===void 0){console.error("THREE.BufferGeometry: .computeTangents() failed. Missing required attributes (index, position, normal or uv)");return}let i=t.position,r=t.normal,o=t.uv;this.hasAttribute("tangent")===!1&&this.setAttribute("tangent",new hn(new Float32Array(4*i.count),4));let s=this.getAttribute("tangent"),a=[],c=[];for(let H=0;H<i.count;H++)a[H]=new k,c[H]=new k;let l=new k,u=new k,f=new k,h=new nt,p=new nt,v=new nt,E=new k,m=new k;function g(H,se,y){l.fromBufferAttribute(i,H),u.fromBufferAttribute(i,se),f.fromBufferAttribute(i,y),h.fromBufferAttribute(o,H),p.fromBufferAttribute(o,se),v.fromBufferAttribute(o,y),u.sub(l),f.sub(l),p.sub(h),v.sub(h);let S=1/(p.x*v.y-v.x*p.y);isFinite(S)&&(E.copy(u).multiplyScalar(v.y).addScaledVector(f,-p.y).multiplyScalar(S),m.copy(f).multiplyScalar(p.x).addScaledVector(u,-v.x).multiplyScalar(S),a[H].add(E),a[se].add(E),a[y].add(E),c[H].add(m),c[se].add(m),c[y].add(m))}let C=this.groups;C.length===0&&(C=[{start:0,count:e.count}]);for(let H=0,se=C.length;H<se;++H){let y=C[H],S=y.start,W=y.count;for(let z=S,$=S+W;z<$;z+=3)g(e.getX(z+0),e.getX(z+1),e.getX(z+2))}let M=new k,I=new k,B=new k,N=new k;function A(H){B.fromBufferAttribute(r,H),N.copy(B);let se=a[H];M.copy(se),M.sub(B.multiplyScalar(B.dot(se))).normalize(),I.crossVectors(N,se);let S=I.dot(c[H])<0?-1:1;s.setXYZW(H,M.x,M.y,M.z,S)}for(let H=0,se=C.length;H<se;++H){let y=C[H],S=y.start,W=y.count;for(let z=S,$=S+W;z<$;z+=3)A(e.getX(z+0)),A(e.getX(z+1)),A(e.getX(z+2))}}computeVertexNormals(){let e=this.index,t=this.getAttribute("position");if(t!==void 0){let i=this.getAttribute("normal");if(i===void 0)i=new hn(new Float32Array(t.count*3),3),this.setAttribute("normal",i);else for(let h=0,p=i.count;h<p;h++)i.setXYZ(h,0,0,0);let r=new k,o=new k,s=new k,a=new k,c=new k,l=new k,u=new k,f=new k;if(e)for(let h=0,p=e.count;h<p;h+=3){let v=e.getX(h+0),E=e.getX(h+1),m=e.getX(h+2);r.fromBufferAttribute(t,v),o.fromBufferAttribute(t,E),s.fromBufferAttribute(t,m),u.subVectors(s,o),f.subVectors(r,o),u.cross(f),a.fromBufferAttribute(i,v),c.fromBufferAttribute(i,E),l.fromBufferAttribute(i,m),a.add(u),c.add(u),l.add(u),i.setXYZ(v,a.x,a.y,a.z),i.setXYZ(E,c.x,c.y,c.z),i.setXYZ(m,l.x,l.y,l.z)}else for(let h=0,p=t.count;h<p;h+=3)r.fromBufferAttribute(t,h+0),o.fromBufferAttribute(t,h+1),s.fromBufferAttribute(t,h+2),u.subVectors(s,o),f.subVectors(r,o),u.cross(f),i.setXYZ(h+0,u.x,u.y,u.z),i.setXYZ(h+1,u.x,u.y,u.z),i.setXYZ(h+2,u.x,u.y,u.z);this.normalizeNormals(),i.needsUpdate=!0}}normalizeNormals(){let e=this.attributes.normal;for(let t=0,i=e.count;t<i;t++)zt.fromBufferAttribute(e,t),zt.normalize(),e.setXYZ(t,zt.x,zt.y,zt.z)}toNonIndexed(){function e(a,c){let l=a.array,u=a.itemSize,f=a.normalized,h=new l.constructor(c.length*u),p=0,v=0;for(let E=0,m=c.length;E<m;E++){a.isInterleavedBufferAttribute?p=c[E]*a.data.stride+a.offset:p=c[E]*u;for(let g=0;g<u;g++)h[v++]=l[p++]}return new hn(h,u,f)}if(this.index===null)return console.warn("THREE.BufferGeometry.toNonIndexed(): BufferGeometry is already non-indexed."),this;let t=new n,i=this.index.array,r=this.attributes;for(let a in r){let c=r[a],l=e(c,i);t.setAttribute(a,l)}let o=this.morphAttributes;for(let a in o){let c=[],l=o[a];for(let u=0,f=l.length;u<f;u++){let h=l[u],p=e(h,i);c.push(p)}t.morphAttributes[a]=c}t.morphTargetsRelative=this.morphTargetsRelative;let s=this.groups;for(let a=0,c=s.length;a<c;a++){let l=s[a];t.addGroup(l.start,l.count,l.materialIndex)}return t}toJSON(){let e={metadata:{version:4.6,type:"BufferGeometry",generator:"BufferGeometry.toJSON"}};if(e.uuid=this.uuid,e.type=this.type,this.name!==""&&(e.name=this.name),Object.keys(this.userData).length>0&&(e.userData=this.userData),this.parameters!==void 0){let c=this.parameters;for(let l in c)c[l]!==void 0&&(e[l]=c[l]);return e}e.data={attributes:{}};let t=this.index;t!==null&&(e.data.index={type:t.array.constructor.name,array:Array.prototype.slice.call(t.array)});let i=this.attributes;for(let c in i){let l=i[c];e.data.attributes[c]=l.toJSON(e.data)}let r={},o=!1;for(let c in this.morphAttributes){let l=this.morphAttributes[c],u=[];for(let f=0,h=l.length;f<h;f++){let p=l[f];u.push(p.toJSON(e.data))}u.length>0&&(r[c]=u,o=!0)}o&&(e.data.morphAttributes=r,e.data.morphTargetsRelative=this.morphTargetsRelative);let s=this.groups;s.length>0&&(e.data.groups=JSON.parse(JSON.stringify(s)));let a=this.boundingSphere;return a!==null&&(e.data.boundingSphere={center:a.center.toArray(),radius:a.radius}),e}clone(){return new this.constructor().copy(this)}copy(e){this.index=null,this.attributes={},this.morphAttributes={},this.groups=[],this.boundingBox=null,this.boundingSphere=null;let t={};this.name=e.name;let i=e.index;i!==null&&this.setIndex(i.clone(t));let r=e.attributes;for(let l in r){let u=r[l];this.setAttribute(l,u.clone(t))}let o=e.morphAttributes;for(let l in o){let u=[],f=o[l];for(let h=0,p=f.length;h<p;h++)u.push(f[h].clone(t));this.morphAttributes[l]=u}this.morphTargetsRelative=e.morphTargetsRelative;let s=e.groups;for(let l=0,u=s.length;l<u;l++){let f=s[l];this.addGroup(f.start,f.count,f.materialIndex)}let a=e.boundingBox;a!==null&&(this.boundingBox=a.clone());let c=e.boundingSphere;return c!==null&&(this.boundingSphere=c.clone()),this.drawRange.start=e.drawRange.start,this.drawRange.count=e.drawRange.count,this.userData=e.userData,this}dispose(){this.dispatchEvent({type:"dispose"})}},o0=new Dt,Or=new Ll,ll=new oa,s0=new k,ul=new k,dl=new k,fl=new k,Lh=new k,hl=new k,a0=new k,pl=new k,dn=class extends pn{constructor(e=new Bi,t=new Ol){super(),this.isMesh=!0,this.type="Mesh",this.geometry=e,this.material=t,this.updateMorphTargets()}copy(e,t){return super.copy(e,t),e.morphTargetInfluences!==void 0&&(this.morphTargetInfluences=e.morphTargetInfluences.slice()),e.morphTargetDictionary!==void 0&&(this.morphTargetDictionary=Object.assign({},e.morphTargetDictionary)),this.material=Array.isArray(e.material)?e.material.slice():e.material,this.geometry=e.geometry,this}updateMorphTargets(){let t=this.geometry.morphAttributes,i=Object.keys(t);if(i.length>0){let r=t[i[0]];if(r!==void 0){this.morphTargetInfluences=[],this.morphTargetDictionary={};for(let o=0,s=r.length;o<s;o++){let a=r[o].name||String(o);this.morphTargetInfluences.push(0),this.morphTargetDictionary[a]=o}}}}getVertexPosition(e,t){let i=this.geometry,r=i.attributes.position,o=i.morphAttributes.position,s=i.morphTargetsRelative;t.fromBufferAttribute(r,e);let a=this.morphTargetInfluences;if(o&&a){hl.set(0,0,0);for(let c=0,l=o.length;c<l;c++){let u=a[c],f=o[c];u!==0&&(Lh.fromBufferAttribute(f,e),s?hl.addScaledVector(Lh,u):hl.addScaledVector(Lh.sub(t),u))}t.add(hl)}return t}raycast(e,t){let i=this.geometry,r=this.material,o=this.matrixWorld;r!==void 0&&(i.boundingSphere===null&&i.computeBoundingSphere(),ll.copy(i.boundingSphere),ll.applyMatrix4(o),Or.copy(e.ray).recast(e.near),!(ll.containsPoint(Or.origin)===!1&&(Or.intersectSphere(ll,s0)===null||Or.origin.distanceToSquared(s0)>(e.far-e.near)**2))&&(o0.copy(o).invert(),Or.copy(e.ray).applyMatrix4(o0),!(i.boundingBox!==null&&Or.intersectsBox(i.boundingBox)===!1)&&this._computeIntersections(e,t,Or)))}_computeIntersections(e,t,i){let r,o=this.geometry,s=this.material,a=o.index,c=o.attributes.position,l=o.attributes.uv,u=o.attributes.uv1,f=o.attributes.normal,h=o.groups,p=o.drawRange;if(a!==null)if(Array.isArray(s))for(let v=0,E=h.length;v<E;v++){let m=h[v],g=s[m.materialIndex],C=Math.max(m.start,p.start),M=Math.min(a.count,Math.min(m.start+m.count,p.start+p.count));for(let I=C,B=M;I<B;I+=3){let N=a.getX(I),A=a.getX(I+1),H=a.getX(I+2);r=ml(this,g,e,i,l,u,f,N,A,H),r&&(r.faceIndex=Math.floor(I/3),r.face.materialIndex=m.materialIndex,t.push(r))}}else{let v=Math.max(0,p.start),E=Math.min(a.count,p.start+p.count);for(let m=v,g=E;m<g;m+=3){let C=a.getX(m),M=a.getX(m+1),I=a.getX(m+2);r=ml(this,s,e,i,l,u,f,C,M,I),r&&(r.faceIndex=Math.floor(m/3),t.push(r))}}else if(c!==void 0)if(Array.isArray(s))for(let v=0,E=h.length;v<E;v++){let m=h[v],g=s[m.materialIndex],C=Math.max(m.start,p.start),M=Math.min(c.count,Math.min(m.start+m.count,p.start+p.count));for(let I=C,B=M;I<B;I+=3){let N=I,A=I+1,H=I+2;r=ml(this,g,e,i,l,u,f,N,A,H),r&&(r.faceIndex=Math.floor(I/3),r.face.materialIndex=m.materialIndex,t.push(r))}}else{let v=Math.max(0,p.start),E=Math.min(c.count,p.start+p.count);for(let m=v,g=E;m<g;m+=3){let C=m,M=m+1,I=m+2;r=ml(this,s,e,i,l,u,f,C,M,I),r&&(r.faceIndex=Math.floor(m/3),t.push(r))}}}};function QT(n,e,t,i,r,o,s,a){let c;if(e.side===fn?c=i.intersectTriangle(s,o,r,!0,a):c=i.intersectTriangle(r,o,s,e.side===rr,a),c===null)return null;pl.copy(a),pl.applyMatrix4(n.matrixWorld);let l=t.ray.origin.distanceTo(pl);return l<t.near||l>t.far?null:{distance:l,point:pl.clone(),object:n}}function ml(n,e,t,i,r,o,s,a,c,l){n.getVertexPosition(a,ul),n.getVertexPosition(c,dl),n.getVertexPosition(l,fl);let u=QT(n,e,t,i,ul,dl,fl,a0);if(u){let f=new k;Vr.getBarycoord(a0,ul,dl,fl,f),r&&(u.uv=Vr.getInterpolatedAttribute(r,a,c,l,f,new nt)),o&&(u.uv1=Vr.getInterpolatedAttribute(o,a,c,l,f,new nt)),s&&(u.normal=Vr.getInterpolatedAttribute(s,a,c,l,f,new k),u.normal.dot(i.direction)>0&&u.normal.multiplyScalar(-1));let h={a,b:c,c:l,normal:new k,materialIndex:0};Vr.getNormal(ul,dl,fl,h.normal),u.face=h,u.barycoord=f}return u}var Xr=class n extends Bi{constructor(e=1,t=1,i=1,r=1,o=1,s=1){super(),this.type="BoxGeometry",this.parameters={width:e,height:t,depth:i,widthSegments:r,heightSegments:o,depthSegments:s};let a=this;r=Math.floor(r),o=Math.floor(o),s=Math.floor(s);let c=[],l=[],u=[],f=[],h=0,p=0;v("z","y","x",-1,-1,i,t,e,s,o,0),v("z","y","x",1,-1,i,t,-e,s,o,1),v("x","z","y",1,1,e,i,t,r,s,2),v("x","z","y",1,-1,e,i,-t,r,s,3),v("x","y","z",1,-1,e,t,i,r,o,4),v("x","y","z",-1,-1,e,t,-i,r,o,5),this.setIndex(c),this.setAttribute("position",new ki(l,3)),this.setAttribute("normal",new ki(u,3)),this.setAttribute("uv",new ki(f,2));function v(E,m,g,C,M,I,B,N,A,H,se){let y=I/A,S=B/H,W=I/2,z=B/2,$=N/2,ee=A+1,V=H+1,ie=0,j=0,pe=new k;for(let me=0;me<V;me++){let be=me*S-z;for(let it=0;it<ee;it++){let ut=it*y-W;pe[E]=ut*C,pe[m]=be*M,pe[g]=$,l.push(pe.x,pe.y,pe.z),pe[E]=0,pe[m]=0,pe[g]=N>0?1:-1,u.push(pe.x,pe.y,pe.z),f.push(it/A),f.push(1-me/H),ie+=1}}for(let me=0;me<H;me++)for(let be=0;be<A;be++){let it=h+be+ee*me,ut=h+be+ee*(me+1),q=h+(be+1)+ee*(me+1),te=h+(be+1)+ee*me;c.push(it,ut,te),c.push(ut,q,te),j+=6}a.addGroup(p,j,se),p+=j,h+=ie}}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.width,e.height,e.depth,e.widthSegments,e.heightSegments,e.depthSegments)}};function rs(n){let e={};for(let t in n){e[t]={};for(let i in n[t]){let r=n[t][i];r&&(r.isColor||r.isMatrix3||r.isMatrix4||r.isVector2||r.isVector3||r.isVector4||r.isTexture||r.isQuaternion)?r.isRenderTargetTexture?(console.warn("UniformsUtils: Textures of render targets cannot be cloned via cloneUniforms() or mergeUniforms()."),e[t][i]=null):e[t][i]=r.clone():Array.isArray(r)?e[t][i]=r.slice():e[t][i]=r}}return e}function tn(n){let e={};for(let t=0;t<n.length;t++){let i=rs(n[t]);for(let r in i)e[r]=i[r]}return e}function eC(n){let e=[];for(let t=0;t<n.length;t++)e.push(n[t].clone());return e}function nx(n){let e=n.getRenderTarget();return e===null?n.outputColorSpace:e.isXRRenderTarget===!0?e.texture.colorSpace:lt.workingColorSpace}var tC={clone:rs,merge:tn},nC=`void main() {
	gl_Position = projectionMatrix * modelViewMatrix * vec4( position, 1.0 );
}`,iC=`void main() {
	gl_FragColor = vec4( 1.0, 0.0, 0.0, 1.0 );
}`,ui=class extends qr{constructor(e){super(),this.isShaderMaterial=!0,this.type="ShaderMaterial",this.defines={},this.uniforms={},this.uniformsGroups=[],this.vertexShader=nC,this.fragmentShader=iC,this.linewidth=1,this.wireframe=!1,this.wireframeLinewidth=1,this.fog=!1,this.lights=!1,this.clipping=!1,this.forceSinglePass=!0,this.extensions={clipCullDistance:!1,multiDraw:!1},this.defaultAttributeValues={color:[1,1,1],uv:[0,0],uv1:[0,0]},this.index0AttributeName=void 0,this.uniformsNeedUpdate=!1,this.glslVersion=null,e!==void 0&&this.setValues(e)}copy(e){return super.copy(e),this.fragmentShader=e.fragmentShader,this.vertexShader=e.vertexShader,this.uniforms=rs(e.uniforms),this.uniformsGroups=eC(e.uniformsGroups),this.defines=Object.assign({},e.defines),this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.fog=e.fog,this.lights=e.lights,this.clipping=e.clipping,this.extensions=Object.assign({},e.extensions),this.glslVersion=e.glslVersion,this}toJSON(e){let t=super.toJSON(e);t.glslVersion=this.glslVersion,t.uniforms={};for(let r in this.uniforms){let s=this.uniforms[r].value;s&&s.isTexture?t.uniforms[r]={type:"t",value:s.toJSON(e).uuid}:s&&s.isColor?t.uniforms[r]={type:"c",value:s.getHex()}:s&&s.isVector2?t.uniforms[r]={type:"v2",value:s.toArray()}:s&&s.isVector3?t.uniforms[r]={type:"v3",value:s.toArray()}:s&&s.isVector4?t.uniforms[r]={type:"v4",value:s.toArray()}:s&&s.isMatrix3?t.uniforms[r]={type:"m3",value:s.toArray()}:s&&s.isMatrix4?t.uniforms[r]={type:"m4",value:s.toArray()}:t.uniforms[r]={value:s}}Object.keys(this.defines).length>0&&(t.defines=this.defines),t.vertexShader=this.vertexShader,t.fragmentShader=this.fragmentShader,t.lights=this.lights,t.clipping=this.clipping;let i={};for(let r in this.extensions)this.extensions[r]===!0&&(i[r]=!0);return Object.keys(i).length>0&&(t.extensions=i),t}},Ul=class extends pn{constructor(){super(),this.isCamera=!0,this.type="Camera",this.matrixWorldInverse=new Dt,this.projectionMatrix=new Dt,this.projectionMatrixInverse=new Dt,this.coordinateSystem=Oi}copy(e,t){return super.copy(e,t),this.matrixWorldInverse.copy(e.matrixWorldInverse),this.projectionMatrix.copy(e.projectionMatrix),this.projectionMatrixInverse.copy(e.projectionMatrixInverse),this.coordinateSystem=e.coordinateSystem,this}getWorldDirection(e){return super.getWorldDirection(e).negate()}updateMatrixWorld(e){super.updateMatrixWorld(e),this.matrixWorldInverse.copy(this.matrixWorld).invert()}updateWorldMatrix(e,t){super.updateWorldMatrix(e,t),this.matrixWorldInverse.copy(this.matrixWorld).invert()}clone(){return new this.constructor().copy(this)}},Qi=new k,c0=new nt,l0=new nt,nn=class extends Ul{constructor(e=50,t=1,i=.1,r=2e3){super(),this.isPerspectiveCamera=!0,this.type="PerspectiveCamera",this.fov=e,this.zoom=1,this.near=i,this.far=r,this.focus=10,this.aspect=t,this.view=null,this.filmGauge=35,this.filmOffset=0,this.updateProjectionMatrix()}copy(e,t){return super.copy(e,t),this.fov=e.fov,this.zoom=e.zoom,this.near=e.near,this.far=e.far,this.focus=e.focus,this.aspect=e.aspect,this.view=e.view===null?null:Object.assign({},e.view),this.filmGauge=e.filmGauge,this.filmOffset=e.filmOffset,this}setFocalLength(e){let t=.5*this.getFilmHeight()/e;this.fov=Ap*2*Math.atan(t),this.updateProjectionMatrix()}getFocalLength(){let e=Math.tan(hh*.5*this.fov);return .5*this.getFilmHeight()/e}getEffectiveFOV(){return Ap*2*Math.atan(Math.tan(hh*.5*this.fov)/this.zoom)}getFilmWidth(){return this.filmGauge*Math.min(this.aspect,1)}getFilmHeight(){return this.filmGauge/Math.max(this.aspect,1)}getViewBounds(e,t,i){Qi.set(-1,-1,.5).applyMatrix4(this.projectionMatrixInverse),t.set(Qi.x,Qi.y).multiplyScalar(-e/Qi.z),Qi.set(1,1,.5).applyMatrix4(this.projectionMatrixInverse),i.set(Qi.x,Qi.y).multiplyScalar(-e/Qi.z)}getViewSize(e,t){return this.getViewBounds(e,c0,l0),t.subVectors(l0,c0)}setViewOffset(e,t,i,r,o,s){this.aspect=e/t,this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=e,this.view.fullHeight=t,this.view.offsetX=i,this.view.offsetY=r,this.view.width=o,this.view.height=s,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let e=this.near,t=e*Math.tan(hh*.5*this.fov)/this.zoom,i=2*t,r=this.aspect*i,o=-.5*r,s=this.view;if(this.view!==null&&this.view.enabled){let c=s.fullWidth,l=s.fullHeight;o+=s.offsetX*r/c,t-=s.offsetY*i/l,r*=s.width/c,i*=s.height/l}let a=this.filmOffset;a!==0&&(o+=e*a/this.getFilmWidth()),this.projectionMatrix.makePerspective(o,o+r,t,t-i,e,this.far,this.coordinateSystem),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(e){let t=super.toJSON(e);return t.object.fov=this.fov,t.object.zoom=this.zoom,t.object.near=this.near,t.object.far=this.far,t.object.focus=this.focus,t.object.aspect=this.aspect,this.view!==null&&(t.object.view=Object.assign({},this.view)),t.object.filmGauge=this.filmGauge,t.object.filmOffset=this.filmOffset,t}},Wo=-90,$o=1,Pp=class extends pn{constructor(e,t,i){super(),this.type="CubeCamera",this.renderTarget=i,this.coordinateSystem=null,this.activeMipmapLevel=0;let r=new nn(Wo,$o,e,t);r.layers=this.layers,this.add(r);let o=new nn(Wo,$o,e,t);o.layers=this.layers,this.add(o);let s=new nn(Wo,$o,e,t);s.layers=this.layers,this.add(s);let a=new nn(Wo,$o,e,t);a.layers=this.layers,this.add(a);let c=new nn(Wo,$o,e,t);c.layers=this.layers,this.add(c);let l=new nn(Wo,$o,e,t);l.layers=this.layers,this.add(l)}updateCoordinateSystem(){let e=this.coordinateSystem,t=this.children.concat(),[i,r,o,s,a,c]=t;for(let l of t)this.remove(l);if(e===Oi)i.up.set(0,1,0),i.lookAt(1,0,0),r.up.set(0,1,0),r.lookAt(-1,0,0),o.up.set(0,0,-1),o.lookAt(0,1,0),s.up.set(0,0,1),s.lookAt(0,-1,0),a.up.set(0,1,0),a.lookAt(0,0,1),c.up.set(0,1,0),c.lookAt(0,0,-1);else if(e===Rl)i.up.set(0,-1,0),i.lookAt(-1,0,0),r.up.set(0,-1,0),r.lookAt(1,0,0),o.up.set(0,0,1),o.lookAt(0,1,0),s.up.set(0,0,-1),s.lookAt(0,-1,0),a.up.set(0,-1,0),a.lookAt(0,0,1),c.up.set(0,-1,0),c.lookAt(0,0,-1);else throw new Error("THREE.CubeCamera.updateCoordinateSystem(): Invalid coordinate system: "+e);for(let l of t)this.add(l),l.updateMatrixWorld()}update(e,t){this.parent===null&&this.updateMatrixWorld();let{renderTarget:i,activeMipmapLevel:r}=this;this.coordinateSystem!==e.coordinateSystem&&(this.coordinateSystem=e.coordinateSystem,this.updateCoordinateSystem());let[o,s,a,c,l,u]=this.children,f=e.getRenderTarget(),h=e.getActiveCubeFace(),p=e.getActiveMipmapLevel(),v=e.xr.enabled;e.xr.enabled=!1;let E=i.texture.generateMipmaps;i.texture.generateMipmaps=!1,e.setRenderTarget(i,0,r),e.render(t,o),e.setRenderTarget(i,1,r),e.render(t,s),e.setRenderTarget(i,2,r),e.render(t,a),e.setRenderTarget(i,3,r),e.render(t,c),e.setRenderTarget(i,4,r),e.render(t,l),i.texture.generateMipmaps=E,e.setRenderTarget(i,5,r),e.render(t,u),e.setRenderTarget(f,h,p),e.xr.enabled=v,i.texture.needsPMREMUpdate=!0}},Bl=class extends Cn{constructor(e,t,i,r,o,s,a,c,l,u){e=e!==void 0?e:[],t=t!==void 0?t:es,super(e,t,i,r,o,s,a,c,l,u),this.isCubeTexture=!0,this.flipY=!1}get images(){return this.image}set images(e){this.image=e}},Lp=class extends Ui{constructor(e=1,t={}){super(e,e,t),this.isWebGLCubeRenderTarget=!0;let i={width:e,height:e,depth:1},r=[i,i,i,i,i,i];this.texture=new Bl(r,t.mapping,t.wrapS,t.wrapT,t.magFilter,t.minFilter,t.format,t.type,t.anisotropy,t.colorSpace),this.texture.isRenderTargetTexture=!0,this.texture.generateMipmaps=t.generateMipmaps!==void 0?t.generateMipmaps:!1,this.texture.minFilter=t.minFilter!==void 0?t.minFilter:Zn}fromEquirectangularTexture(e,t){this.texture.type=t.type,this.texture.colorSpace=t.colorSpace,this.texture.generateMipmaps=t.generateMipmaps,this.texture.minFilter=t.minFilter,this.texture.magFilter=t.magFilter;let i={uniforms:{tEquirect:{value:null}},vertexShader:`

				varying vec3 vWorldDirection;

				vec3 transformDirection( in vec3 dir, in mat4 matrix ) {

					return normalize( ( matrix * vec4( dir, 0.0 ) ).xyz );

				}

				void main() {

					vWorldDirection = transformDirection( position, modelMatrix );

					#include <begin_vertex>
					#include <project_vertex>

				}
			`,fragmentShader:`

				uniform sampler2D tEquirect;

				varying vec3 vWorldDirection;

				#include <common>

				void main() {

					vec3 direction = normalize( vWorldDirection );

					vec2 sampleUV = equirectUv( direction );

					gl_FragColor = texture2D( tEquirect, sampleUV );

				}
			`},r=new Xr(5,5,5),o=new ui({name:"CubemapFromEquirect",uniforms:rs(i.uniforms),vertexShader:i.vertexShader,fragmentShader:i.fragmentShader,side:fn,blending:nr});o.uniforms.tEquirect.value=t;let s=new dn(r,o),a=t.minFilter;return t.minFilter===jr&&(t.minFilter=Zn),new Pp(1,10,this).update(e,s),t.minFilter=a,s.geometry.dispose(),s.material.dispose(),this}clear(e,t,i,r){let o=e.getRenderTarget();for(let s=0;s<6;s++)e.setRenderTarget(this,s),e.clear(t,i,r);e.setRenderTarget(o)}},Oh=new k,rC=new k,oC=new Ge,Pi=class{constructor(e=new k(1,0,0),t=0){this.isPlane=!0,this.normal=e,this.constant=t}set(e,t){return this.normal.copy(e),this.constant=t,this}setComponents(e,t,i,r){return this.normal.set(e,t,i),this.constant=r,this}setFromNormalAndCoplanarPoint(e,t){return this.normal.copy(e),this.constant=-t.dot(this.normal),this}setFromCoplanarPoints(e,t,i){let r=Oh.subVectors(i,t).cross(rC.subVectors(e,t)).normalize();return this.setFromNormalAndCoplanarPoint(r,e),this}copy(e){return this.normal.copy(e.normal),this.constant=e.constant,this}normalize(){let e=1/this.normal.length();return this.normal.multiplyScalar(e),this.constant*=e,this}negate(){return this.constant*=-1,this.normal.negate(),this}distanceToPoint(e){return this.normal.dot(e)+this.constant}distanceToSphere(e){return this.distanceToPoint(e.center)-e.radius}projectPoint(e,t){return t.copy(e).addScaledVector(this.normal,-this.distanceToPoint(e))}intersectLine(e,t){let i=e.delta(Oh),r=this.normal.dot(i);if(r===0)return this.distanceToPoint(e.start)===0?t.copy(e.start):null;let o=-(e.start.dot(this.normal)+this.constant)/r;return o<0||o>1?null:t.copy(e.start).addScaledVector(i,o)}intersectsLine(e){let t=this.distanceToPoint(e.start),i=this.distanceToPoint(e.end);return t<0&&i>0||i<0&&t>0}intersectsBox(e){return e.intersectsPlane(this)}intersectsSphere(e){return e.intersectsPlane(this)}coplanarPoint(e){return e.copy(this.normal).multiplyScalar(-this.constant)}applyMatrix4(e,t){let i=t||oC.getNormalMatrix(e),r=this.coplanarPoint(Oh).applyMatrix4(e),o=this.normal.applyMatrix3(i).normalize();return this.constant=-r.dot(o),this}translate(e){return this.constant-=e.dot(this.normal),this}equals(e){return e.normal.equals(this.normal)&&e.constant===this.constant}clone(){return new this.constructor().copy(this)}},kr=new oa,gl=new k,aa=class{constructor(e=new Pi,t=new Pi,i=new Pi,r=new Pi,o=new Pi,s=new Pi){this.planes=[e,t,i,r,o,s]}set(e,t,i,r,o,s){let a=this.planes;return a[0].copy(e),a[1].copy(t),a[2].copy(i),a[3].copy(r),a[4].copy(o),a[5].copy(s),this}copy(e){let t=this.planes;for(let i=0;i<6;i++)t[i].copy(e.planes[i]);return this}setFromProjectionMatrix(e,t=Oi){let i=this.planes,r=e.elements,o=r[0],s=r[1],a=r[2],c=r[3],l=r[4],u=r[5],f=r[6],h=r[7],p=r[8],v=r[9],E=r[10],m=r[11],g=r[12],C=r[13],M=r[14],I=r[15];if(i[0].setComponents(c-o,h-l,m-p,I-g).normalize(),i[1].setComponents(c+o,h+l,m+p,I+g).normalize(),i[2].setComponents(c+s,h+u,m+v,I+C).normalize(),i[3].setComponents(c-s,h-u,m-v,I-C).normalize(),i[4].setComponents(c-a,h-f,m-E,I-M).normalize(),t===Oi)i[5].setComponents(c+a,h+f,m+E,I+M).normalize();else if(t===Rl)i[5].setComponents(a,f,E,M).normalize();else throw new Error("THREE.Frustum.setFromProjectionMatrix(): Invalid coordinate system: "+t);return this}intersectsObject(e){if(e.boundingSphere!==void 0)e.boundingSphere===null&&e.computeBoundingSphere(),kr.copy(e.boundingSphere).applyMatrix4(e.matrixWorld);else{let t=e.geometry;t.boundingSphere===null&&t.computeBoundingSphere(),kr.copy(t.boundingSphere).applyMatrix4(e.matrixWorld)}return this.intersectsSphere(kr)}intersectsSprite(e){return kr.center.set(0,0,0),kr.radius=.7071067811865476,kr.applyMatrix4(e.matrixWorld),this.intersectsSphere(kr)}intersectsSphere(e){let t=this.planes,i=e.center,r=-e.radius;for(let o=0;o<6;o++)if(t[o].distanceToPoint(i)<r)return!1;return!0}intersectsBox(e){let t=this.planes;for(let i=0;i<6;i++){let r=t[i];if(gl.x=r.normal.x>0?e.max.x:e.min.x,gl.y=r.normal.y>0?e.max.y:e.min.y,gl.z=r.normal.z>0?e.max.z:e.min.z,r.distanceToPoint(gl)<0)return!1}return!0}containsPoint(e){let t=this.planes;for(let i=0;i<6;i++)if(t[i].distanceToPoint(e)<0)return!1;return!0}clone(){return new this.constructor().copy(this)}};function ix(){let n=null,e=!1,t=null,i=null;function r(o,s){t(o,s),i=n.requestAnimationFrame(r)}return{start:function(){e!==!0&&t!==null&&(i=n.requestAnimationFrame(r),e=!0)},stop:function(){n.cancelAnimationFrame(i),e=!1},setAnimationLoop:function(o){t=o},setContext:function(o){n=o}}}function sC(n){let e=new WeakMap;function t(a,c){let l=a.array,u=a.usage,f=l.byteLength,h=n.createBuffer();n.bindBuffer(c,h),n.bufferData(c,l,u),a.onUploadCallback();let p;if(l instanceof Float32Array)p=n.FLOAT;else if(l instanceof Uint16Array)a.isFloat16BufferAttribute?p=n.HALF_FLOAT:p=n.UNSIGNED_SHORT;else if(l instanceof Int16Array)p=n.SHORT;else if(l instanceof Uint32Array)p=n.UNSIGNED_INT;else if(l instanceof Int32Array)p=n.INT;else if(l instanceof Int8Array)p=n.BYTE;else if(l instanceof Uint8Array)p=n.UNSIGNED_BYTE;else if(l instanceof Uint8ClampedArray)p=n.UNSIGNED_BYTE;else throw new Error("THREE.WebGLAttributes: Unsupported buffer data format: "+l);return{buffer:h,type:p,bytesPerElement:l.BYTES_PER_ELEMENT,version:a.version,size:f}}function i(a,c,l){let u=c.array,f=c.updateRanges;if(n.bindBuffer(l,a),f.length===0)n.bufferSubData(l,0,u);else{f.sort((p,v)=>p.start-v.start);let h=0;for(let p=1;p<f.length;p++){let v=f[h],E=f[p];E.start<=v.start+v.count+1?v.count=Math.max(v.count,E.start+E.count-v.start):(++h,f[h]=E)}f.length=h+1;for(let p=0,v=f.length;p<v;p++){let E=f[p];n.bufferSubData(l,E.start*u.BYTES_PER_ELEMENT,u,E.start,E.count)}c.clearUpdateRanges()}c.onUploadCallback()}function r(a){return a.isInterleavedBufferAttribute&&(a=a.data),e.get(a)}function o(a){a.isInterleavedBufferAttribute&&(a=a.data);let c=e.get(a);c&&(n.deleteBuffer(c.buffer),e.delete(a))}function s(a,c){if(a.isInterleavedBufferAttribute&&(a=a.data),a.isGLBufferAttribute){let u=e.get(a);(!u||u.version<a.version)&&e.set(a,{buffer:a.buffer,type:a.type,bytesPerElement:a.elementSize,version:a.version});return}let l=e.get(a);if(l===void 0)e.set(a,t(a,c));else if(l.version<a.version){if(l.size!==a.array.byteLength)throw new Error("THREE.WebGLAttributes: The size of the buffer attribute's array buffer does not match the original size. Resizing buffer attributes is not supported.");i(l.buffer,a,c),l.version=a.version}}return{get:r,remove:o,update:s}}var Hl=class n extends Bi{constructor(e=1,t=1,i=1,r=1){super(),this.type="PlaneGeometry",this.parameters={width:e,height:t,widthSegments:i,heightSegments:r};let o=e/2,s=t/2,a=Math.floor(i),c=Math.floor(r),l=a+1,u=c+1,f=e/a,h=t/c,p=[],v=[],E=[],m=[];for(let g=0;g<u;g++){let C=g*h-s;for(let M=0;M<l;M++){let I=M*f-o;v.push(I,-C,0),E.push(0,0,1),m.push(M/a),m.push(1-g/c)}}for(let g=0;g<c;g++)for(let C=0;C<a;C++){let M=C+l*g,I=C+l*(g+1),B=C+1+l*(g+1),N=C+1+l*g;p.push(M,I,N),p.push(I,B,N)}this.setIndex(p),this.setAttribute("position",new ki(v,3)),this.setAttribute("normal",new ki(E,3)),this.setAttribute("uv",new ki(m,2))}copy(e){return super.copy(e),this.parameters=Object.assign({},e.parameters),this}static fromJSON(e){return new n(e.width,e.height,e.widthSegments,e.heightSegments)}},aC=`#ifdef USE_ALPHAHASH
	if ( diffuseColor.a < getAlphaHashThreshold( vPosition ) ) discard;
#endif`,cC=`#ifdef USE_ALPHAHASH
	const float ALPHA_HASH_SCALE = 0.05;
	float hash2D( vec2 value ) {
		return fract( 1.0e4 * sin( 17.0 * value.x + 0.1 * value.y ) * ( 0.1 + abs( sin( 13.0 * value.y + value.x ) ) ) );
	}
	float hash3D( vec3 value ) {
		return hash2D( vec2( hash2D( value.xy ), value.z ) );
	}
	float getAlphaHashThreshold( vec3 position ) {
		float maxDeriv = max(
			length( dFdx( position.xyz ) ),
			length( dFdy( position.xyz ) )
		);
		float pixScale = 1.0 / ( ALPHA_HASH_SCALE * maxDeriv );
		vec2 pixScales = vec2(
			exp2( floor( log2( pixScale ) ) ),
			exp2( ceil( log2( pixScale ) ) )
		);
		vec2 alpha = vec2(
			hash3D( floor( pixScales.x * position.xyz ) ),
			hash3D( floor( pixScales.y * position.xyz ) )
		);
		float lerpFactor = fract( log2( pixScale ) );
		float x = ( 1.0 - lerpFactor ) * alpha.x + lerpFactor * alpha.y;
		float a = min( lerpFactor, 1.0 - lerpFactor );
		vec3 cases = vec3(
			x * x / ( 2.0 * a * ( 1.0 - a ) ),
			( x - 0.5 * a ) / ( 1.0 - a ),
			1.0 - ( ( 1.0 - x ) * ( 1.0 - x ) / ( 2.0 * a * ( 1.0 - a ) ) )
		);
		float threshold = ( x < ( 1.0 - a ) )
			? ( ( x < a ) ? cases.x : cases.y )
			: cases.z;
		return clamp( threshold , 1.0e-6, 1.0 );
	}
#endif`,lC=`#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, vAlphaMapUv ).g;
#endif`,uC=`#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,dC=`#ifdef USE_ALPHATEST
	#ifdef ALPHA_TO_COVERAGE
	diffuseColor.a = smoothstep( alphaTest, alphaTest + fwidth( diffuseColor.a ), diffuseColor.a );
	if ( diffuseColor.a == 0.0 ) discard;
	#else
	if ( diffuseColor.a < alphaTest ) discard;
	#endif
#endif`,fC=`#ifdef USE_ALPHATEST
	uniform float alphaTest;
#endif`,hC=`#ifdef USE_AOMAP
	float ambientOcclusion = ( texture2D( aoMap, vAoMapUv ).r - 1.0 ) * aoMapIntensity + 1.0;
	reflectedLight.indirectDiffuse *= ambientOcclusion;
	#if defined( USE_CLEARCOAT ) 
		clearcoatSpecularIndirect *= ambientOcclusion;
	#endif
	#if defined( USE_SHEEN ) 
		sheenSpecularIndirect *= ambientOcclusion;
	#endif
	#if defined( USE_ENVMAP ) && defined( STANDARD )
		float dotNV = saturate( dot( geometryNormal, geometryViewDir ) );
		reflectedLight.indirectSpecular *= computeSpecularOcclusion( dotNV, ambientOcclusion, material.roughness );
	#endif
#endif`,pC=`#ifdef USE_AOMAP
	uniform sampler2D aoMap;
	uniform float aoMapIntensity;
#endif`,mC=`#ifdef USE_BATCHING
	#if ! defined( GL_ANGLE_multi_draw )
	#define gl_DrawID _gl_DrawID
	uniform int _gl_DrawID;
	#endif
	uniform highp sampler2D batchingTexture;
	uniform highp usampler2D batchingIdTexture;
	mat4 getBatchingMatrix( const in float i ) {
		int size = textureSize( batchingTexture, 0 ).x;
		int j = int( i ) * 4;
		int x = j % size;
		int y = j / size;
		vec4 v1 = texelFetch( batchingTexture, ivec2( x, y ), 0 );
		vec4 v2 = texelFetch( batchingTexture, ivec2( x + 1, y ), 0 );
		vec4 v3 = texelFetch( batchingTexture, ivec2( x + 2, y ), 0 );
		vec4 v4 = texelFetch( batchingTexture, ivec2( x + 3, y ), 0 );
		return mat4( v1, v2, v3, v4 );
	}
	float getIndirectIndex( const in int i ) {
		int size = textureSize( batchingIdTexture, 0 ).x;
		int x = i % size;
		int y = i / size;
		return float( texelFetch( batchingIdTexture, ivec2( x, y ), 0 ).r );
	}
#endif
#ifdef USE_BATCHING_COLOR
	uniform sampler2D batchingColorTexture;
	vec3 getBatchingColor( const in float i ) {
		int size = textureSize( batchingColorTexture, 0 ).x;
		int j = int( i );
		int x = j % size;
		int y = j / size;
		return texelFetch( batchingColorTexture, ivec2( x, y ), 0 ).rgb;
	}
#endif`,gC=`#ifdef USE_BATCHING
	mat4 batchingMatrix = getBatchingMatrix( getIndirectIndex( gl_DrawID ) );
#endif`,vC=`vec3 transformed = vec3( position );
#ifdef USE_ALPHAHASH
	vPosition = vec3( position );
#endif`,yC=`vec3 objectNormal = vec3( normal );
#ifdef USE_TANGENT
	vec3 objectTangent = vec3( tangent.xyz );
#endif`,_C=`float G_BlinnPhong_Implicit( ) {
	return 0.25;
}
float D_BlinnPhong( const in float shininess, const in float dotNH ) {
	return RECIPROCAL_PI * ( shininess * 0.5 + 1.0 ) * pow( dotNH, shininess );
}
vec3 BRDF_BlinnPhong( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in vec3 specularColor, const in float shininess ) {
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNH = saturate( dot( normal, halfDir ) );
	float dotVH = saturate( dot( viewDir, halfDir ) );
	vec3 F = F_Schlick( specularColor, 1.0, dotVH );
	float G = G_BlinnPhong_Implicit( );
	float D = D_BlinnPhong( shininess, dotNH );
	return F * ( G * D );
} // validated`,xC=`#ifdef USE_IRIDESCENCE
	const mat3 XYZ_TO_REC709 = mat3(
		 3.2404542, -0.9692660,  0.0556434,
		-1.5371385,  1.8760108, -0.2040259,
		-0.4985314,  0.0415560,  1.0572252
	);
	vec3 Fresnel0ToIor( vec3 fresnel0 ) {
		vec3 sqrtF0 = sqrt( fresnel0 );
		return ( vec3( 1.0 ) + sqrtF0 ) / ( vec3( 1.0 ) - sqrtF0 );
	}
	vec3 IorToFresnel0( vec3 transmittedIor, float incidentIor ) {
		return pow2( ( transmittedIor - vec3( incidentIor ) ) / ( transmittedIor + vec3( incidentIor ) ) );
	}
	float IorToFresnel0( float transmittedIor, float incidentIor ) {
		return pow2( ( transmittedIor - incidentIor ) / ( transmittedIor + incidentIor ));
	}
	vec3 evalSensitivity( float OPD, vec3 shift ) {
		float phase = 2.0 * PI * OPD * 1.0e-9;
		vec3 val = vec3( 5.4856e-13, 4.4201e-13, 5.2481e-13 );
		vec3 pos = vec3( 1.6810e+06, 1.7953e+06, 2.2084e+06 );
		vec3 var = vec3( 4.3278e+09, 9.3046e+09, 6.6121e+09 );
		vec3 xyz = val * sqrt( 2.0 * PI * var ) * cos( pos * phase + shift ) * exp( - pow2( phase ) * var );
		xyz.x += 9.7470e-14 * sqrt( 2.0 * PI * 4.5282e+09 ) * cos( 2.2399e+06 * phase + shift[ 0 ] ) * exp( - 4.5282e+09 * pow2( phase ) );
		xyz /= 1.0685e-7;
		vec3 rgb = XYZ_TO_REC709 * xyz;
		return rgb;
	}
	vec3 evalIridescence( float outsideIOR, float eta2, float cosTheta1, float thinFilmThickness, vec3 baseF0 ) {
		vec3 I;
		float iridescenceIOR = mix( outsideIOR, eta2, smoothstep( 0.0, 0.03, thinFilmThickness ) );
		float sinTheta2Sq = pow2( outsideIOR / iridescenceIOR ) * ( 1.0 - pow2( cosTheta1 ) );
		float cosTheta2Sq = 1.0 - sinTheta2Sq;
		if ( cosTheta2Sq < 0.0 ) {
			return vec3( 1.0 );
		}
		float cosTheta2 = sqrt( cosTheta2Sq );
		float R0 = IorToFresnel0( iridescenceIOR, outsideIOR );
		float R12 = F_Schlick( R0, 1.0, cosTheta1 );
		float T121 = 1.0 - R12;
		float phi12 = 0.0;
		if ( iridescenceIOR < outsideIOR ) phi12 = PI;
		float phi21 = PI - phi12;
		vec3 baseIOR = Fresnel0ToIor( clamp( baseF0, 0.0, 0.9999 ) );		vec3 R1 = IorToFresnel0( baseIOR, iridescenceIOR );
		vec3 R23 = F_Schlick( R1, 1.0, cosTheta2 );
		vec3 phi23 = vec3( 0.0 );
		if ( baseIOR[ 0 ] < iridescenceIOR ) phi23[ 0 ] = PI;
		if ( baseIOR[ 1 ] < iridescenceIOR ) phi23[ 1 ] = PI;
		if ( baseIOR[ 2 ] < iridescenceIOR ) phi23[ 2 ] = PI;
		float OPD = 2.0 * iridescenceIOR * thinFilmThickness * cosTheta2;
		vec3 phi = vec3( phi21 ) + phi23;
		vec3 R123 = clamp( R12 * R23, 1e-5, 0.9999 );
		vec3 r123 = sqrt( R123 );
		vec3 Rs = pow2( T121 ) * R23 / ( vec3( 1.0 ) - R123 );
		vec3 C0 = R12 + Rs;
		I = C0;
		vec3 Cm = Rs - T121;
		for ( int m = 1; m <= 2; ++ m ) {
			Cm *= r123;
			vec3 Sm = 2.0 * evalSensitivity( float( m ) * OPD, float( m ) * phi );
			I += Cm * Sm;
		}
		return max( I, vec3( 0.0 ) );
	}
#endif`,EC=`#ifdef USE_BUMPMAP
	uniform sampler2D bumpMap;
	uniform float bumpScale;
	vec2 dHdxy_fwd() {
		vec2 dSTdx = dFdx( vBumpMapUv );
		vec2 dSTdy = dFdy( vBumpMapUv );
		float Hll = bumpScale * texture2D( bumpMap, vBumpMapUv ).x;
		float dBx = bumpScale * texture2D( bumpMap, vBumpMapUv + dSTdx ).x - Hll;
		float dBy = bumpScale * texture2D( bumpMap, vBumpMapUv + dSTdy ).x - Hll;
		return vec2( dBx, dBy );
	}
	vec3 perturbNormalArb( vec3 surf_pos, vec3 surf_norm, vec2 dHdxy, float faceDirection ) {
		vec3 vSigmaX = normalize( dFdx( surf_pos.xyz ) );
		vec3 vSigmaY = normalize( dFdy( surf_pos.xyz ) );
		vec3 vN = surf_norm;
		vec3 R1 = cross( vSigmaY, vN );
		vec3 R2 = cross( vN, vSigmaX );
		float fDet = dot( vSigmaX, R1 ) * faceDirection;
		vec3 vGrad = sign( fDet ) * ( dHdxy.x * R1 + dHdxy.y * R2 );
		return normalize( abs( fDet ) * surf_norm - vGrad );
	}
#endif`,SC=`#if NUM_CLIPPING_PLANES > 0
	vec4 plane;
	#ifdef ALPHA_TO_COVERAGE
		float distanceToPlane, distanceGradient;
		float clipOpacity = 1.0;
		#pragma unroll_loop_start
		for ( int i = 0; i < UNION_CLIPPING_PLANES; i ++ ) {
			plane = clippingPlanes[ i ];
			distanceToPlane = - dot( vClipPosition, plane.xyz ) + plane.w;
			distanceGradient = fwidth( distanceToPlane ) / 2.0;
			clipOpacity *= smoothstep( - distanceGradient, distanceGradient, distanceToPlane );
			if ( clipOpacity == 0.0 ) discard;
		}
		#pragma unroll_loop_end
		#if UNION_CLIPPING_PLANES < NUM_CLIPPING_PLANES
			float unionClipOpacity = 1.0;
			#pragma unroll_loop_start
			for ( int i = UNION_CLIPPING_PLANES; i < NUM_CLIPPING_PLANES; i ++ ) {
				plane = clippingPlanes[ i ];
				distanceToPlane = - dot( vClipPosition, plane.xyz ) + plane.w;
				distanceGradient = fwidth( distanceToPlane ) / 2.0;
				unionClipOpacity *= 1.0 - smoothstep( - distanceGradient, distanceGradient, distanceToPlane );
			}
			#pragma unroll_loop_end
			clipOpacity *= 1.0 - unionClipOpacity;
		#endif
		diffuseColor.a *= clipOpacity;
		if ( diffuseColor.a == 0.0 ) discard;
	#else
		#pragma unroll_loop_start
		for ( int i = 0; i < UNION_CLIPPING_PLANES; i ++ ) {
			plane = clippingPlanes[ i ];
			if ( dot( vClipPosition, plane.xyz ) > plane.w ) discard;
		}
		#pragma unroll_loop_end
		#if UNION_CLIPPING_PLANES < NUM_CLIPPING_PLANES
			bool clipped = true;
			#pragma unroll_loop_start
			for ( int i = UNION_CLIPPING_PLANES; i < NUM_CLIPPING_PLANES; i ++ ) {
				plane = clippingPlanes[ i ];
				clipped = ( dot( vClipPosition, plane.xyz ) > plane.w ) && clipped;
			}
			#pragma unroll_loop_end
			if ( clipped ) discard;
		#endif
	#endif
#endif`,bC=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
	uniform vec4 clippingPlanes[ NUM_CLIPPING_PLANES ];
#endif`,MC=`#if NUM_CLIPPING_PLANES > 0
	varying vec3 vClipPosition;
#endif`,wC=`#if NUM_CLIPPING_PLANES > 0
	vClipPosition = - mvPosition.xyz;
#endif`,TC=`#if defined( USE_COLOR_ALPHA )
	diffuseColor *= vColor;
#elif defined( USE_COLOR )
	diffuseColor.rgb *= vColor;
#endif`,CC=`#if defined( USE_COLOR_ALPHA )
	varying vec4 vColor;
#elif defined( USE_COLOR )
	varying vec3 vColor;
#endif`,IC=`#if defined( USE_COLOR_ALPHA )
	varying vec4 vColor;
#elif defined( USE_COLOR ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	varying vec3 vColor;
#endif`,AC=`#if defined( USE_COLOR_ALPHA )
	vColor = vec4( 1.0 );
#elif defined( USE_COLOR ) || defined( USE_INSTANCING_COLOR ) || defined( USE_BATCHING_COLOR )
	vColor = vec3( 1.0 );
#endif
#ifdef USE_COLOR
	vColor *= color;
#endif
#ifdef USE_INSTANCING_COLOR
	vColor.xyz *= instanceColor.xyz;
#endif
#ifdef USE_BATCHING_COLOR
	vec3 batchingColor = getBatchingColor( getIndirectIndex( gl_DrawID ) );
	vColor.xyz *= batchingColor.xyz;
#endif`,DC=`#define PI 3.141592653589793
#define PI2 6.283185307179586
#define PI_HALF 1.5707963267948966
#define RECIPROCAL_PI 0.3183098861837907
#define RECIPROCAL_PI2 0.15915494309189535
#define EPSILON 1e-6
#ifndef saturate
#define saturate( a ) clamp( a, 0.0, 1.0 )
#endif
#define whiteComplement( a ) ( 1.0 - saturate( a ) )
float pow2( const in float x ) { return x*x; }
vec3 pow2( const in vec3 x ) { return x*x; }
float pow3( const in float x ) { return x*x*x; }
float pow4( const in float x ) { float x2 = x*x; return x2*x2; }
float max3( const in vec3 v ) { return max( max( v.x, v.y ), v.z ); }
float average( const in vec3 v ) { return dot( v, vec3( 0.3333333 ) ); }
highp float rand( const in vec2 uv ) {
	const highp float a = 12.9898, b = 78.233, c = 43758.5453;
	highp float dt = dot( uv.xy, vec2( a,b ) ), sn = mod( dt, PI );
	return fract( sin( sn ) * c );
}
#ifdef HIGH_PRECISION
	float precisionSafeLength( vec3 v ) { return length( v ); }
#else
	float precisionSafeLength( vec3 v ) {
		float maxComponent = max3( abs( v ) );
		return length( v / maxComponent ) * maxComponent;
	}
#endif
struct IncidentLight {
	vec3 color;
	vec3 direction;
	bool visible;
};
struct ReflectedLight {
	vec3 directDiffuse;
	vec3 directSpecular;
	vec3 indirectDiffuse;
	vec3 indirectSpecular;
};
#ifdef USE_ALPHAHASH
	varying vec3 vPosition;
#endif
vec3 transformDirection( in vec3 dir, in mat4 matrix ) {
	return normalize( ( matrix * vec4( dir, 0.0 ) ).xyz );
}
vec3 inverseTransformDirection( in vec3 dir, in mat4 matrix ) {
	return normalize( ( vec4( dir, 0.0 ) * matrix ).xyz );
}
mat3 transposeMat3( const in mat3 m ) {
	mat3 tmp;
	tmp[ 0 ] = vec3( m[ 0 ].x, m[ 1 ].x, m[ 2 ].x );
	tmp[ 1 ] = vec3( m[ 0 ].y, m[ 1 ].y, m[ 2 ].y );
	tmp[ 2 ] = vec3( m[ 0 ].z, m[ 1 ].z, m[ 2 ].z );
	return tmp;
}
bool isPerspectiveMatrix( mat4 m ) {
	return m[ 2 ][ 3 ] == - 1.0;
}
vec2 equirectUv( in vec3 dir ) {
	float u = atan( dir.z, dir.x ) * RECIPROCAL_PI2 + 0.5;
	float v = asin( clamp( dir.y, - 1.0, 1.0 ) ) * RECIPROCAL_PI + 0.5;
	return vec2( u, v );
}
vec3 BRDF_Lambert( const in vec3 diffuseColor ) {
	return RECIPROCAL_PI * diffuseColor;
}
vec3 F_Schlick( const in vec3 f0, const in float f90, const in float dotVH ) {
	float fresnel = exp2( ( - 5.55473 * dotVH - 6.98316 ) * dotVH );
	return f0 * ( 1.0 - fresnel ) + ( f90 * fresnel );
}
float F_Schlick( const in float f0, const in float f90, const in float dotVH ) {
	float fresnel = exp2( ( - 5.55473 * dotVH - 6.98316 ) * dotVH );
	return f0 * ( 1.0 - fresnel ) + ( f90 * fresnel );
} // validated`,RC=`#ifdef ENVMAP_TYPE_CUBE_UV
	#define cubeUV_minMipLevel 4.0
	#define cubeUV_minTileSize 16.0
	float getFace( vec3 direction ) {
		vec3 absDirection = abs( direction );
		float face = - 1.0;
		if ( absDirection.x > absDirection.z ) {
			if ( absDirection.x > absDirection.y )
				face = direction.x > 0.0 ? 0.0 : 3.0;
			else
				face = direction.y > 0.0 ? 1.0 : 4.0;
		} else {
			if ( absDirection.z > absDirection.y )
				face = direction.z > 0.0 ? 2.0 : 5.0;
			else
				face = direction.y > 0.0 ? 1.0 : 4.0;
		}
		return face;
	}
	vec2 getUV( vec3 direction, float face ) {
		vec2 uv;
		if ( face == 0.0 ) {
			uv = vec2( direction.z, direction.y ) / abs( direction.x );
		} else if ( face == 1.0 ) {
			uv = vec2( - direction.x, - direction.z ) / abs( direction.y );
		} else if ( face == 2.0 ) {
			uv = vec2( - direction.x, direction.y ) / abs( direction.z );
		} else if ( face == 3.0 ) {
			uv = vec2( - direction.z, direction.y ) / abs( direction.x );
		} else if ( face == 4.0 ) {
			uv = vec2( - direction.x, direction.z ) / abs( direction.y );
		} else {
			uv = vec2( direction.x, direction.y ) / abs( direction.z );
		}
		return 0.5 * ( uv + 1.0 );
	}
	vec3 bilinearCubeUV( sampler2D envMap, vec3 direction, float mipInt ) {
		float face = getFace( direction );
		float filterInt = max( cubeUV_minMipLevel - mipInt, 0.0 );
		mipInt = max( mipInt, cubeUV_minMipLevel );
		float faceSize = exp2( mipInt );
		highp vec2 uv = getUV( direction, face ) * ( faceSize - 2.0 ) + 1.0;
		if ( face > 2.0 ) {
			uv.y += faceSize;
			face -= 3.0;
		}
		uv.x += face * faceSize;
		uv.x += filterInt * 3.0 * cubeUV_minTileSize;
		uv.y += 4.0 * ( exp2( CUBEUV_MAX_MIP ) - faceSize );
		uv.x *= CUBEUV_TEXEL_WIDTH;
		uv.y *= CUBEUV_TEXEL_HEIGHT;
		#ifdef texture2DGradEXT
			return texture2DGradEXT( envMap, uv, vec2( 0.0 ), vec2( 0.0 ) ).rgb;
		#else
			return texture2D( envMap, uv ).rgb;
		#endif
	}
	#define cubeUV_r0 1.0
	#define cubeUV_m0 - 2.0
	#define cubeUV_r1 0.8
	#define cubeUV_m1 - 1.0
	#define cubeUV_r4 0.4
	#define cubeUV_m4 2.0
	#define cubeUV_r5 0.305
	#define cubeUV_m5 3.0
	#define cubeUV_r6 0.21
	#define cubeUV_m6 4.0
	float roughnessToMip( float roughness ) {
		float mip = 0.0;
		if ( roughness >= cubeUV_r1 ) {
			mip = ( cubeUV_r0 - roughness ) * ( cubeUV_m1 - cubeUV_m0 ) / ( cubeUV_r0 - cubeUV_r1 ) + cubeUV_m0;
		} else if ( roughness >= cubeUV_r4 ) {
			mip = ( cubeUV_r1 - roughness ) * ( cubeUV_m4 - cubeUV_m1 ) / ( cubeUV_r1 - cubeUV_r4 ) + cubeUV_m1;
		} else if ( roughness >= cubeUV_r5 ) {
			mip = ( cubeUV_r4 - roughness ) * ( cubeUV_m5 - cubeUV_m4 ) / ( cubeUV_r4 - cubeUV_r5 ) + cubeUV_m4;
		} else if ( roughness >= cubeUV_r6 ) {
			mip = ( cubeUV_r5 - roughness ) * ( cubeUV_m6 - cubeUV_m5 ) / ( cubeUV_r5 - cubeUV_r6 ) + cubeUV_m5;
		} else {
			mip = - 2.0 * log2( 1.16 * roughness );		}
		return mip;
	}
	vec4 textureCubeUV( sampler2D envMap, vec3 sampleDir, float roughness ) {
		float mip = clamp( roughnessToMip( roughness ), cubeUV_m0, CUBEUV_MAX_MIP );
		float mipF = fract( mip );
		float mipInt = floor( mip );
		vec3 color0 = bilinearCubeUV( envMap, sampleDir, mipInt );
		if ( mipF == 0.0 ) {
			return vec4( color0, 1.0 );
		} else {
			vec3 color1 = bilinearCubeUV( envMap, sampleDir, mipInt + 1.0 );
			return vec4( mix( color0, color1, mipF ), 1.0 );
		}
	}
#endif`,NC=`vec3 transformedNormal = objectNormal;
#ifdef USE_TANGENT
	vec3 transformedTangent = objectTangent;
#endif
#ifdef USE_BATCHING
	mat3 bm = mat3( batchingMatrix );
	transformedNormal /= vec3( dot( bm[ 0 ], bm[ 0 ] ), dot( bm[ 1 ], bm[ 1 ] ), dot( bm[ 2 ], bm[ 2 ] ) );
	transformedNormal = bm * transformedNormal;
	#ifdef USE_TANGENT
		transformedTangent = bm * transformedTangent;
	#endif
#endif
#ifdef USE_INSTANCING
	mat3 im = mat3( instanceMatrix );
	transformedNormal /= vec3( dot( im[ 0 ], im[ 0 ] ), dot( im[ 1 ], im[ 1 ] ), dot( im[ 2 ], im[ 2 ] ) );
	transformedNormal = im * transformedNormal;
	#ifdef USE_TANGENT
		transformedTangent = im * transformedTangent;
	#endif
#endif
transformedNormal = normalMatrix * transformedNormal;
#ifdef FLIP_SIDED
	transformedNormal = - transformedNormal;
#endif
#ifdef USE_TANGENT
	transformedTangent = ( modelViewMatrix * vec4( transformedTangent, 0.0 ) ).xyz;
	#ifdef FLIP_SIDED
		transformedTangent = - transformedTangent;
	#endif
#endif`,PC=`#ifdef USE_DISPLACEMENTMAP
	uniform sampler2D displacementMap;
	uniform float displacementScale;
	uniform float displacementBias;
#endif`,LC=`#ifdef USE_DISPLACEMENTMAP
	transformed += normalize( objectNormal ) * ( texture2D( displacementMap, vDisplacementMapUv ).x * displacementScale + displacementBias );
#endif`,OC=`#ifdef USE_EMISSIVEMAP
	vec4 emissiveColor = texture2D( emissiveMap, vEmissiveMapUv );
	totalEmissiveRadiance *= emissiveColor.rgb;
#endif`,kC=`#ifdef USE_EMISSIVEMAP
	uniform sampler2D emissiveMap;
#endif`,FC="gl_FragColor = linearToOutputTexel( gl_FragColor );",UC=`
const mat3 LINEAR_SRGB_TO_LINEAR_DISPLAY_P3 = mat3(
	vec3( 0.8224621, 0.177538, 0.0 ),
	vec3( 0.0331941, 0.9668058, 0.0 ),
	vec3( 0.0170827, 0.0723974, 0.9105199 )
);
const mat3 LINEAR_DISPLAY_P3_TO_LINEAR_SRGB = mat3(
	vec3( 1.2249401, - 0.2249404, 0.0 ),
	vec3( - 0.0420569, 1.0420571, 0.0 ),
	vec3( - 0.0196376, - 0.0786361, 1.0982735 )
);
vec4 LinearSRGBToLinearDisplayP3( in vec4 value ) {
	return vec4( value.rgb * LINEAR_SRGB_TO_LINEAR_DISPLAY_P3, value.a );
}
vec4 LinearDisplayP3ToLinearSRGB( in vec4 value ) {
	return vec4( value.rgb * LINEAR_DISPLAY_P3_TO_LINEAR_SRGB, value.a );
}
vec4 LinearTransferOETF( in vec4 value ) {
	return value;
}
vec4 sRGBTransferOETF( in vec4 value ) {
	return vec4( mix( pow( value.rgb, vec3( 0.41666 ) ) * 1.055 - vec3( 0.055 ), value.rgb * 12.92, vec3( lessThanEqual( value.rgb, vec3( 0.0031308 ) ) ) ), value.a );
}`,BC=`#ifdef USE_ENVMAP
	#ifdef ENV_WORLDPOS
		vec3 cameraToFrag;
		if ( isOrthographic ) {
			cameraToFrag = normalize( vec3( - viewMatrix[ 0 ][ 2 ], - viewMatrix[ 1 ][ 2 ], - viewMatrix[ 2 ][ 2 ] ) );
		} else {
			cameraToFrag = normalize( vWorldPosition - cameraPosition );
		}
		vec3 worldNormal = inverseTransformDirection( normal, viewMatrix );
		#ifdef ENVMAP_MODE_REFLECTION
			vec3 reflectVec = reflect( cameraToFrag, worldNormal );
		#else
			vec3 reflectVec = refract( cameraToFrag, worldNormal, refractionRatio );
		#endif
	#else
		vec3 reflectVec = vReflect;
	#endif
	#ifdef ENVMAP_TYPE_CUBE
		vec4 envColor = textureCube( envMap, envMapRotation * vec3( flipEnvMap * reflectVec.x, reflectVec.yz ) );
	#else
		vec4 envColor = vec4( 0.0 );
	#endif
	#ifdef ENVMAP_BLENDING_MULTIPLY
		outgoingLight = mix( outgoingLight, outgoingLight * envColor.xyz, specularStrength * reflectivity );
	#elif defined( ENVMAP_BLENDING_MIX )
		outgoingLight = mix( outgoingLight, envColor.xyz, specularStrength * reflectivity );
	#elif defined( ENVMAP_BLENDING_ADD )
		outgoingLight += envColor.xyz * specularStrength * reflectivity;
	#endif
#endif`,HC=`#ifdef USE_ENVMAP
	uniform float envMapIntensity;
	uniform float flipEnvMap;
	uniform mat3 envMapRotation;
	#ifdef ENVMAP_TYPE_CUBE
		uniform samplerCube envMap;
	#else
		uniform sampler2D envMap;
	#endif
	
#endif`,VC=`#ifdef USE_ENVMAP
	uniform float reflectivity;
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		varying vec3 vWorldPosition;
		uniform float refractionRatio;
	#else
		varying vec3 vReflect;
	#endif
#endif`,zC=`#ifdef USE_ENVMAP
	#if defined( USE_BUMPMAP ) || defined( USE_NORMALMAP ) || defined( PHONG ) || defined( LAMBERT )
		#define ENV_WORLDPOS
	#endif
	#ifdef ENV_WORLDPOS
		
		varying vec3 vWorldPosition;
	#else
		varying vec3 vReflect;
		uniform float refractionRatio;
	#endif
#endif`,GC=`#ifdef USE_ENVMAP
	#ifdef ENV_WORLDPOS
		vWorldPosition = worldPosition.xyz;
	#else
		vec3 cameraToVertex;
		if ( isOrthographic ) {
			cameraToVertex = normalize( vec3( - viewMatrix[ 0 ][ 2 ], - viewMatrix[ 1 ][ 2 ], - viewMatrix[ 2 ][ 2 ] ) );
		} else {
			cameraToVertex = normalize( worldPosition.xyz - cameraPosition );
		}
		vec3 worldNormal = inverseTransformDirection( transformedNormal, viewMatrix );
		#ifdef ENVMAP_MODE_REFLECTION
			vReflect = reflect( cameraToVertex, worldNormal );
		#else
			vReflect = refract( cameraToVertex, worldNormal, refractionRatio );
		#endif
	#endif
#endif`,jC=`#ifdef USE_FOG
	vFogDepth = - mvPosition.z;
#endif`,WC=`#ifdef USE_FOG
	varying float vFogDepth;
#endif`,$C=`#ifdef USE_FOG
	#ifdef FOG_EXP2
		float fogFactor = 1.0 - exp( - fogDensity * fogDensity * vFogDepth * vFogDepth );
	#else
		float fogFactor = smoothstep( fogNear, fogFar, vFogDepth );
	#endif
	gl_FragColor.rgb = mix( gl_FragColor.rgb, fogColor, fogFactor );
#endif`,qC=`#ifdef USE_FOG
	uniform vec3 fogColor;
	varying float vFogDepth;
	#ifdef FOG_EXP2
		uniform float fogDensity;
	#else
		uniform float fogNear;
		uniform float fogFar;
	#endif
#endif`,XC=`#ifdef USE_GRADIENTMAP
	uniform sampler2D gradientMap;
#endif
vec3 getGradientIrradiance( vec3 normal, vec3 lightDirection ) {
	float dotNL = dot( normal, lightDirection );
	vec2 coord = vec2( dotNL * 0.5 + 0.5, 0.0 );
	#ifdef USE_GRADIENTMAP
		return vec3( texture2D( gradientMap, coord ).r );
	#else
		vec2 fw = fwidth( coord ) * 0.5;
		return mix( vec3( 0.7 ), vec3( 1.0 ), smoothstep( 0.7 - fw.x, 0.7 + fw.x, coord.x ) );
	#endif
}`,YC=`#ifdef USE_LIGHTMAP
	uniform sampler2D lightMap;
	uniform float lightMapIntensity;
#endif`,ZC=`LambertMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularStrength = specularStrength;`,KC=`varying vec3 vViewPosition;
struct LambertMaterial {
	vec3 diffuseColor;
	float specularStrength;
};
void RE_Direct_Lambert( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in LambertMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Lambert( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in LambertMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_Lambert
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Lambert`,JC=`uniform bool receiveShadow;
uniform vec3 ambientLightColor;
#if defined( USE_LIGHT_PROBES )
	uniform vec3 lightProbe[ 9 ];
#endif
vec3 shGetIrradianceAt( in vec3 normal, in vec3 shCoefficients[ 9 ] ) {
	float x = normal.x, y = normal.y, z = normal.z;
	vec3 result = shCoefficients[ 0 ] * 0.886227;
	result += shCoefficients[ 1 ] * 2.0 * 0.511664 * y;
	result += shCoefficients[ 2 ] * 2.0 * 0.511664 * z;
	result += shCoefficients[ 3 ] * 2.0 * 0.511664 * x;
	result += shCoefficients[ 4 ] * 2.0 * 0.429043 * x * y;
	result += shCoefficients[ 5 ] * 2.0 * 0.429043 * y * z;
	result += shCoefficients[ 6 ] * ( 0.743125 * z * z - 0.247708 );
	result += shCoefficients[ 7 ] * 2.0 * 0.429043 * x * z;
	result += shCoefficients[ 8 ] * 0.429043 * ( x * x - y * y );
	return result;
}
vec3 getLightProbeIrradiance( const in vec3 lightProbe[ 9 ], const in vec3 normal ) {
	vec3 worldNormal = inverseTransformDirection( normal, viewMatrix );
	vec3 irradiance = shGetIrradianceAt( worldNormal, lightProbe );
	return irradiance;
}
vec3 getAmbientLightIrradiance( const in vec3 ambientLightColor ) {
	vec3 irradiance = ambientLightColor;
	return irradiance;
}
float getDistanceAttenuation( const in float lightDistance, const in float cutoffDistance, const in float decayExponent ) {
	float distanceFalloff = 1.0 / max( pow( lightDistance, decayExponent ), 0.01 );
	if ( cutoffDistance > 0.0 ) {
		distanceFalloff *= pow2( saturate( 1.0 - pow4( lightDistance / cutoffDistance ) ) );
	}
	return distanceFalloff;
}
float getSpotAttenuation( const in float coneCosine, const in float penumbraCosine, const in float angleCosine ) {
	return smoothstep( coneCosine, penumbraCosine, angleCosine );
}
#if NUM_DIR_LIGHTS > 0
	struct DirectionalLight {
		vec3 direction;
		vec3 color;
	};
	uniform DirectionalLight directionalLights[ NUM_DIR_LIGHTS ];
	void getDirectionalLightInfo( const in DirectionalLight directionalLight, out IncidentLight light ) {
		light.color = directionalLight.color;
		light.direction = directionalLight.direction;
		light.visible = true;
	}
#endif
#if NUM_POINT_LIGHTS > 0
	struct PointLight {
		vec3 position;
		vec3 color;
		float distance;
		float decay;
	};
	uniform PointLight pointLights[ NUM_POINT_LIGHTS ];
	void getPointLightInfo( const in PointLight pointLight, const in vec3 geometryPosition, out IncidentLight light ) {
		vec3 lVector = pointLight.position - geometryPosition;
		light.direction = normalize( lVector );
		float lightDistance = length( lVector );
		light.color = pointLight.color;
		light.color *= getDistanceAttenuation( lightDistance, pointLight.distance, pointLight.decay );
		light.visible = ( light.color != vec3( 0.0 ) );
	}
#endif
#if NUM_SPOT_LIGHTS > 0
	struct SpotLight {
		vec3 position;
		vec3 direction;
		vec3 color;
		float distance;
		float decay;
		float coneCos;
		float penumbraCos;
	};
	uniform SpotLight spotLights[ NUM_SPOT_LIGHTS ];
	void getSpotLightInfo( const in SpotLight spotLight, const in vec3 geometryPosition, out IncidentLight light ) {
		vec3 lVector = spotLight.position - geometryPosition;
		light.direction = normalize( lVector );
		float angleCos = dot( light.direction, spotLight.direction );
		float spotAttenuation = getSpotAttenuation( spotLight.coneCos, spotLight.penumbraCos, angleCos );
		if ( spotAttenuation > 0.0 ) {
			float lightDistance = length( lVector );
			light.color = spotLight.color * spotAttenuation;
			light.color *= getDistanceAttenuation( lightDistance, spotLight.distance, spotLight.decay );
			light.visible = ( light.color != vec3( 0.0 ) );
		} else {
			light.color = vec3( 0.0 );
			light.visible = false;
		}
	}
#endif
#if NUM_RECT_AREA_LIGHTS > 0
	struct RectAreaLight {
		vec3 color;
		vec3 position;
		vec3 halfWidth;
		vec3 halfHeight;
	};
	uniform sampler2D ltc_1;	uniform sampler2D ltc_2;
	uniform RectAreaLight rectAreaLights[ NUM_RECT_AREA_LIGHTS ];
#endif
#if NUM_HEMI_LIGHTS > 0
	struct HemisphereLight {
		vec3 direction;
		vec3 skyColor;
		vec3 groundColor;
	};
	uniform HemisphereLight hemisphereLights[ NUM_HEMI_LIGHTS ];
	vec3 getHemisphereLightIrradiance( const in HemisphereLight hemiLight, const in vec3 normal ) {
		float dotNL = dot( normal, hemiLight.direction );
		float hemiDiffuseWeight = 0.5 * dotNL + 0.5;
		vec3 irradiance = mix( hemiLight.groundColor, hemiLight.skyColor, hemiDiffuseWeight );
		return irradiance;
	}
#endif`,QC=`#ifdef USE_ENVMAP
	vec3 getIBLIrradiance( const in vec3 normal ) {
		#ifdef ENVMAP_TYPE_CUBE_UV
			vec3 worldNormal = inverseTransformDirection( normal, viewMatrix );
			vec4 envMapColor = textureCubeUV( envMap, envMapRotation * worldNormal, 1.0 );
			return PI * envMapColor.rgb * envMapIntensity;
		#else
			return vec3( 0.0 );
		#endif
	}
	vec3 getIBLRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness ) {
		#ifdef ENVMAP_TYPE_CUBE_UV
			vec3 reflectVec = reflect( - viewDir, normal );
			reflectVec = normalize( mix( reflectVec, normal, roughness * roughness) );
			reflectVec = inverseTransformDirection( reflectVec, viewMatrix );
			vec4 envMapColor = textureCubeUV( envMap, envMapRotation * reflectVec, roughness );
			return envMapColor.rgb * envMapIntensity;
		#else
			return vec3( 0.0 );
		#endif
	}
	#ifdef USE_ANISOTROPY
		vec3 getIBLAnisotropyRadiance( const in vec3 viewDir, const in vec3 normal, const in float roughness, const in vec3 bitangent, const in float anisotropy ) {
			#ifdef ENVMAP_TYPE_CUBE_UV
				vec3 bentNormal = cross( bitangent, viewDir );
				bentNormal = normalize( cross( bentNormal, bitangent ) );
				bentNormal = normalize( mix( bentNormal, normal, pow2( pow2( 1.0 - anisotropy * ( 1.0 - roughness ) ) ) ) );
				return getIBLRadiance( viewDir, bentNormal, roughness );
			#else
				return vec3( 0.0 );
			#endif
		}
	#endif
#endif`,eI=`ToonMaterial material;
material.diffuseColor = diffuseColor.rgb;`,tI=`varying vec3 vViewPosition;
struct ToonMaterial {
	vec3 diffuseColor;
};
void RE_Direct_Toon( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in ToonMaterial material, inout ReflectedLight reflectedLight ) {
	vec3 irradiance = getGradientIrradiance( geometryNormal, directLight.direction ) * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Toon( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in ToonMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_Toon
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Toon`,nI=`BlinnPhongMaterial material;
material.diffuseColor = diffuseColor.rgb;
material.specularColor = specular;
material.specularShininess = shininess;
material.specularStrength = specularStrength;`,iI=`varying vec3 vViewPosition;
struct BlinnPhongMaterial {
	vec3 diffuseColor;
	vec3 specularColor;
	float specularShininess;
	float specularStrength;
};
void RE_Direct_BlinnPhong( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in BlinnPhongMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
	reflectedLight.directSpecular += irradiance * BRDF_BlinnPhong( directLight.direction, geometryViewDir, geometryNormal, material.specularColor, material.specularShininess ) * material.specularStrength;
}
void RE_IndirectDiffuse_BlinnPhong( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in BlinnPhongMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
#define RE_Direct				RE_Direct_BlinnPhong
#define RE_IndirectDiffuse		RE_IndirectDiffuse_BlinnPhong`,rI=`PhysicalMaterial material;
material.diffuseColor = diffuseColor.rgb * ( 1.0 - metalnessFactor );
vec3 dxy = max( abs( dFdx( nonPerturbedNormal ) ), abs( dFdy( nonPerturbedNormal ) ) );
float geometryRoughness = max( max( dxy.x, dxy.y ), dxy.z );
material.roughness = max( roughnessFactor, 0.0525 );material.roughness += geometryRoughness;
material.roughness = min( material.roughness, 1.0 );
#ifdef IOR
	material.ior = ior;
	#ifdef USE_SPECULAR
		float specularIntensityFactor = specularIntensity;
		vec3 specularColorFactor = specularColor;
		#ifdef USE_SPECULAR_COLORMAP
			specularColorFactor *= texture2D( specularColorMap, vSpecularColorMapUv ).rgb;
		#endif
		#ifdef USE_SPECULAR_INTENSITYMAP
			specularIntensityFactor *= texture2D( specularIntensityMap, vSpecularIntensityMapUv ).a;
		#endif
		material.specularF90 = mix( specularIntensityFactor, 1.0, metalnessFactor );
	#else
		float specularIntensityFactor = 1.0;
		vec3 specularColorFactor = vec3( 1.0 );
		material.specularF90 = 1.0;
	#endif
	material.specularColor = mix( min( pow2( ( material.ior - 1.0 ) / ( material.ior + 1.0 ) ) * specularColorFactor, vec3( 1.0 ) ) * specularIntensityFactor, diffuseColor.rgb, metalnessFactor );
#else
	material.specularColor = mix( vec3( 0.04 ), diffuseColor.rgb, metalnessFactor );
	material.specularF90 = 1.0;
#endif
#ifdef USE_CLEARCOAT
	material.clearcoat = clearcoat;
	material.clearcoatRoughness = clearcoatRoughness;
	material.clearcoatF0 = vec3( 0.04 );
	material.clearcoatF90 = 1.0;
	#ifdef USE_CLEARCOATMAP
		material.clearcoat *= texture2D( clearcoatMap, vClearcoatMapUv ).x;
	#endif
	#ifdef USE_CLEARCOAT_ROUGHNESSMAP
		material.clearcoatRoughness *= texture2D( clearcoatRoughnessMap, vClearcoatRoughnessMapUv ).y;
	#endif
	material.clearcoat = saturate( material.clearcoat );	material.clearcoatRoughness = max( material.clearcoatRoughness, 0.0525 );
	material.clearcoatRoughness += geometryRoughness;
	material.clearcoatRoughness = min( material.clearcoatRoughness, 1.0 );
#endif
#ifdef USE_DISPERSION
	material.dispersion = dispersion;
#endif
#ifdef USE_IRIDESCENCE
	material.iridescence = iridescence;
	material.iridescenceIOR = iridescenceIOR;
	#ifdef USE_IRIDESCENCEMAP
		material.iridescence *= texture2D( iridescenceMap, vIridescenceMapUv ).r;
	#endif
	#ifdef USE_IRIDESCENCE_THICKNESSMAP
		material.iridescenceThickness = (iridescenceThicknessMaximum - iridescenceThicknessMinimum) * texture2D( iridescenceThicknessMap, vIridescenceThicknessMapUv ).g + iridescenceThicknessMinimum;
	#else
		material.iridescenceThickness = iridescenceThicknessMaximum;
	#endif
#endif
#ifdef USE_SHEEN
	material.sheenColor = sheenColor;
	#ifdef USE_SHEEN_COLORMAP
		material.sheenColor *= texture2D( sheenColorMap, vSheenColorMapUv ).rgb;
	#endif
	material.sheenRoughness = clamp( sheenRoughness, 0.07, 1.0 );
	#ifdef USE_SHEEN_ROUGHNESSMAP
		material.sheenRoughness *= texture2D( sheenRoughnessMap, vSheenRoughnessMapUv ).a;
	#endif
#endif
#ifdef USE_ANISOTROPY
	#ifdef USE_ANISOTROPYMAP
		mat2 anisotropyMat = mat2( anisotropyVector.x, anisotropyVector.y, - anisotropyVector.y, anisotropyVector.x );
		vec3 anisotropyPolar = texture2D( anisotropyMap, vAnisotropyMapUv ).rgb;
		vec2 anisotropyV = anisotropyMat * normalize( 2.0 * anisotropyPolar.rg - vec2( 1.0 ) ) * anisotropyPolar.b;
	#else
		vec2 anisotropyV = anisotropyVector;
	#endif
	material.anisotropy = length( anisotropyV );
	if( material.anisotropy == 0.0 ) {
		anisotropyV = vec2( 1.0, 0.0 );
	} else {
		anisotropyV /= material.anisotropy;
		material.anisotropy = saturate( material.anisotropy );
	}
	material.alphaT = mix( pow2( material.roughness ), 1.0, pow2( material.anisotropy ) );
	material.anisotropyT = tbn[ 0 ] * anisotropyV.x + tbn[ 1 ] * anisotropyV.y;
	material.anisotropyB = tbn[ 1 ] * anisotropyV.x - tbn[ 0 ] * anisotropyV.y;
#endif`,oI=`struct PhysicalMaterial {
	vec3 diffuseColor;
	float roughness;
	vec3 specularColor;
	float specularF90;
	float dispersion;
	#ifdef USE_CLEARCOAT
		float clearcoat;
		float clearcoatRoughness;
		vec3 clearcoatF0;
		float clearcoatF90;
	#endif
	#ifdef USE_IRIDESCENCE
		float iridescence;
		float iridescenceIOR;
		float iridescenceThickness;
		vec3 iridescenceFresnel;
		vec3 iridescenceF0;
	#endif
	#ifdef USE_SHEEN
		vec3 sheenColor;
		float sheenRoughness;
	#endif
	#ifdef IOR
		float ior;
	#endif
	#ifdef USE_TRANSMISSION
		float transmission;
		float transmissionAlpha;
		float thickness;
		float attenuationDistance;
		vec3 attenuationColor;
	#endif
	#ifdef USE_ANISOTROPY
		float anisotropy;
		float alphaT;
		vec3 anisotropyT;
		vec3 anisotropyB;
	#endif
};
vec3 clearcoatSpecularDirect = vec3( 0.0 );
vec3 clearcoatSpecularIndirect = vec3( 0.0 );
vec3 sheenSpecularDirect = vec3( 0.0 );
vec3 sheenSpecularIndirect = vec3(0.0 );
vec3 Schlick_to_F0( const in vec3 f, const in float f90, const in float dotVH ) {
    float x = clamp( 1.0 - dotVH, 0.0, 1.0 );
    float x2 = x * x;
    float x5 = clamp( x * x2 * x2, 0.0, 0.9999 );
    return ( f - vec3( f90 ) * x5 ) / ( 1.0 - x5 );
}
float V_GGX_SmithCorrelated( const in float alpha, const in float dotNL, const in float dotNV ) {
	float a2 = pow2( alpha );
	float gv = dotNL * sqrt( a2 + ( 1.0 - a2 ) * pow2( dotNV ) );
	float gl = dotNV * sqrt( a2 + ( 1.0 - a2 ) * pow2( dotNL ) );
	return 0.5 / max( gv + gl, EPSILON );
}
float D_GGX( const in float alpha, const in float dotNH ) {
	float a2 = pow2( alpha );
	float denom = pow2( dotNH ) * ( a2 - 1.0 ) + 1.0;
	return RECIPROCAL_PI * a2 / pow2( denom );
}
#ifdef USE_ANISOTROPY
	float V_GGX_SmithCorrelated_Anisotropic( const in float alphaT, const in float alphaB, const in float dotTV, const in float dotBV, const in float dotTL, const in float dotBL, const in float dotNV, const in float dotNL ) {
		float gv = dotNL * length( vec3( alphaT * dotTV, alphaB * dotBV, dotNV ) );
		float gl = dotNV * length( vec3( alphaT * dotTL, alphaB * dotBL, dotNL ) );
		float v = 0.5 / ( gv + gl );
		return saturate(v);
	}
	float D_GGX_Anisotropic( const in float alphaT, const in float alphaB, const in float dotNH, const in float dotTH, const in float dotBH ) {
		float a2 = alphaT * alphaB;
		highp vec3 v = vec3( alphaB * dotTH, alphaT * dotBH, a2 * dotNH );
		highp float v2 = dot( v, v );
		float w2 = a2 / v2;
		return RECIPROCAL_PI * a2 * pow2 ( w2 );
	}
#endif
#ifdef USE_CLEARCOAT
	vec3 BRDF_GGX_Clearcoat( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material) {
		vec3 f0 = material.clearcoatF0;
		float f90 = material.clearcoatF90;
		float roughness = material.clearcoatRoughness;
		float alpha = pow2( roughness );
		vec3 halfDir = normalize( lightDir + viewDir );
		float dotNL = saturate( dot( normal, lightDir ) );
		float dotNV = saturate( dot( normal, viewDir ) );
		float dotNH = saturate( dot( normal, halfDir ) );
		float dotVH = saturate( dot( viewDir, halfDir ) );
		vec3 F = F_Schlick( f0, f90, dotVH );
		float V = V_GGX_SmithCorrelated( alpha, dotNL, dotNV );
		float D = D_GGX( alpha, dotNH );
		return F * ( V * D );
	}
#endif
vec3 BRDF_GGX( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, const in PhysicalMaterial material ) {
	vec3 f0 = material.specularColor;
	float f90 = material.specularF90;
	float roughness = material.roughness;
	float alpha = pow2( roughness );
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	float dotNH = saturate( dot( normal, halfDir ) );
	float dotVH = saturate( dot( viewDir, halfDir ) );
	vec3 F = F_Schlick( f0, f90, dotVH );
	#ifdef USE_IRIDESCENCE
		F = mix( F, material.iridescenceFresnel, material.iridescence );
	#endif
	#ifdef USE_ANISOTROPY
		float dotTL = dot( material.anisotropyT, lightDir );
		float dotTV = dot( material.anisotropyT, viewDir );
		float dotTH = dot( material.anisotropyT, halfDir );
		float dotBL = dot( material.anisotropyB, lightDir );
		float dotBV = dot( material.anisotropyB, viewDir );
		float dotBH = dot( material.anisotropyB, halfDir );
		float V = V_GGX_SmithCorrelated_Anisotropic( material.alphaT, alpha, dotTV, dotBV, dotTL, dotBL, dotNV, dotNL );
		float D = D_GGX_Anisotropic( material.alphaT, alpha, dotNH, dotTH, dotBH );
	#else
		float V = V_GGX_SmithCorrelated( alpha, dotNL, dotNV );
		float D = D_GGX( alpha, dotNH );
	#endif
	return F * ( V * D );
}
vec2 LTC_Uv( const in vec3 N, const in vec3 V, const in float roughness ) {
	const float LUT_SIZE = 64.0;
	const float LUT_SCALE = ( LUT_SIZE - 1.0 ) / LUT_SIZE;
	const float LUT_BIAS = 0.5 / LUT_SIZE;
	float dotNV = saturate( dot( N, V ) );
	vec2 uv = vec2( roughness, sqrt( 1.0 - dotNV ) );
	uv = uv * LUT_SCALE + LUT_BIAS;
	return uv;
}
float LTC_ClippedSphereFormFactor( const in vec3 f ) {
	float l = length( f );
	return max( ( l * l + f.z ) / ( l + 1.0 ), 0.0 );
}
vec3 LTC_EdgeVectorFormFactor( const in vec3 v1, const in vec3 v2 ) {
	float x = dot( v1, v2 );
	float y = abs( x );
	float a = 0.8543985 + ( 0.4965155 + 0.0145206 * y ) * y;
	float b = 3.4175940 + ( 4.1616724 + y ) * y;
	float v = a / b;
	float theta_sintheta = ( x > 0.0 ) ? v : 0.5 * inversesqrt( max( 1.0 - x * x, 1e-7 ) ) - v;
	return cross( v1, v2 ) * theta_sintheta;
}
vec3 LTC_Evaluate( const in vec3 N, const in vec3 V, const in vec3 P, const in mat3 mInv, const in vec3 rectCoords[ 4 ] ) {
	vec3 v1 = rectCoords[ 1 ] - rectCoords[ 0 ];
	vec3 v2 = rectCoords[ 3 ] - rectCoords[ 0 ];
	vec3 lightNormal = cross( v1, v2 );
	if( dot( lightNormal, P - rectCoords[ 0 ] ) < 0.0 ) return vec3( 0.0 );
	vec3 T1, T2;
	T1 = normalize( V - N * dot( V, N ) );
	T2 = - cross( N, T1 );
	mat3 mat = mInv * transposeMat3( mat3( T1, T2, N ) );
	vec3 coords[ 4 ];
	coords[ 0 ] = mat * ( rectCoords[ 0 ] - P );
	coords[ 1 ] = mat * ( rectCoords[ 1 ] - P );
	coords[ 2 ] = mat * ( rectCoords[ 2 ] - P );
	coords[ 3 ] = mat * ( rectCoords[ 3 ] - P );
	coords[ 0 ] = normalize( coords[ 0 ] );
	coords[ 1 ] = normalize( coords[ 1 ] );
	coords[ 2 ] = normalize( coords[ 2 ] );
	coords[ 3 ] = normalize( coords[ 3 ] );
	vec3 vectorFormFactor = vec3( 0.0 );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 0 ], coords[ 1 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 1 ], coords[ 2 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 2 ], coords[ 3 ] );
	vectorFormFactor += LTC_EdgeVectorFormFactor( coords[ 3 ], coords[ 0 ] );
	float result = LTC_ClippedSphereFormFactor( vectorFormFactor );
	return vec3( result );
}
#if defined( USE_SHEEN )
float D_Charlie( float roughness, float dotNH ) {
	float alpha = pow2( roughness );
	float invAlpha = 1.0 / alpha;
	float cos2h = dotNH * dotNH;
	float sin2h = max( 1.0 - cos2h, 0.0078125 );
	return ( 2.0 + invAlpha ) * pow( sin2h, invAlpha * 0.5 ) / ( 2.0 * PI );
}
float V_Neubelt( float dotNV, float dotNL ) {
	return saturate( 1.0 / ( 4.0 * ( dotNL + dotNV - dotNL * dotNV ) ) );
}
vec3 BRDF_Sheen( const in vec3 lightDir, const in vec3 viewDir, const in vec3 normal, vec3 sheenColor, const in float sheenRoughness ) {
	vec3 halfDir = normalize( lightDir + viewDir );
	float dotNL = saturate( dot( normal, lightDir ) );
	float dotNV = saturate( dot( normal, viewDir ) );
	float dotNH = saturate( dot( normal, halfDir ) );
	float D = D_Charlie( sheenRoughness, dotNH );
	float V = V_Neubelt( dotNV, dotNL );
	return sheenColor * ( D * V );
}
#endif
float IBLSheenBRDF( const in vec3 normal, const in vec3 viewDir, const in float roughness ) {
	float dotNV = saturate( dot( normal, viewDir ) );
	float r2 = roughness * roughness;
	float a = roughness < 0.25 ? -339.2 * r2 + 161.4 * roughness - 25.9 : -8.48 * r2 + 14.3 * roughness - 9.95;
	float b = roughness < 0.25 ? 44.0 * r2 - 23.7 * roughness + 3.26 : 1.97 * r2 - 3.27 * roughness + 0.72;
	float DG = exp( a * dotNV + b ) + ( roughness < 0.25 ? 0.0 : 0.1 * ( roughness - 0.25 ) );
	return saturate( DG * RECIPROCAL_PI );
}
vec2 DFGApprox( const in vec3 normal, const in vec3 viewDir, const in float roughness ) {
	float dotNV = saturate( dot( normal, viewDir ) );
	const vec4 c0 = vec4( - 1, - 0.0275, - 0.572, 0.022 );
	const vec4 c1 = vec4( 1, 0.0425, 1.04, - 0.04 );
	vec4 r = roughness * c0 + c1;
	float a004 = min( r.x * r.x, exp2( - 9.28 * dotNV ) ) * r.x + r.y;
	vec2 fab = vec2( - 1.04, 1.04 ) * a004 + r.zw;
	return fab;
}
vec3 EnvironmentBRDF( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float roughness ) {
	vec2 fab = DFGApprox( normal, viewDir, roughness );
	return specularColor * fab.x + specularF90 * fab.y;
}
#ifdef USE_IRIDESCENCE
void computeMultiscatteringIridescence( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float iridescence, const in vec3 iridescenceF0, const in float roughness, inout vec3 singleScatter, inout vec3 multiScatter ) {
#else
void computeMultiscattering( const in vec3 normal, const in vec3 viewDir, const in vec3 specularColor, const in float specularF90, const in float roughness, inout vec3 singleScatter, inout vec3 multiScatter ) {
#endif
	vec2 fab = DFGApprox( normal, viewDir, roughness );
	#ifdef USE_IRIDESCENCE
		vec3 Fr = mix( specularColor, iridescenceF0, iridescence );
	#else
		vec3 Fr = specularColor;
	#endif
	vec3 FssEss = Fr * fab.x + specularF90 * fab.y;
	float Ess = fab.x + fab.y;
	float Ems = 1.0 - Ess;
	vec3 Favg = Fr + ( 1.0 - Fr ) * 0.047619;	vec3 Fms = FssEss * Favg / ( 1.0 - Ems * Favg );
	singleScatter += FssEss;
	multiScatter += Fms * Ems;
}
#if NUM_RECT_AREA_LIGHTS > 0
	void RE_Direct_RectArea_Physical( const in RectAreaLight rectAreaLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
		vec3 normal = geometryNormal;
		vec3 viewDir = geometryViewDir;
		vec3 position = geometryPosition;
		vec3 lightPos = rectAreaLight.position;
		vec3 halfWidth = rectAreaLight.halfWidth;
		vec3 halfHeight = rectAreaLight.halfHeight;
		vec3 lightColor = rectAreaLight.color;
		float roughness = material.roughness;
		vec3 rectCoords[ 4 ];
		rectCoords[ 0 ] = lightPos + halfWidth - halfHeight;		rectCoords[ 1 ] = lightPos - halfWidth - halfHeight;
		rectCoords[ 2 ] = lightPos - halfWidth + halfHeight;
		rectCoords[ 3 ] = lightPos + halfWidth + halfHeight;
		vec2 uv = LTC_Uv( normal, viewDir, roughness );
		vec4 t1 = texture2D( ltc_1, uv );
		vec4 t2 = texture2D( ltc_2, uv );
		mat3 mInv = mat3(
			vec3( t1.x, 0, t1.y ),
			vec3(    0, 1,    0 ),
			vec3( t1.z, 0, t1.w )
		);
		vec3 fresnel = ( material.specularColor * t2.x + ( vec3( 1.0 ) - material.specularColor ) * t2.y );
		reflectedLight.directSpecular += lightColor * fresnel * LTC_Evaluate( normal, viewDir, position, mInv, rectCoords );
		reflectedLight.directDiffuse += lightColor * material.diffuseColor * LTC_Evaluate( normal, viewDir, position, mat3( 1.0 ), rectCoords );
	}
#endif
void RE_Direct_Physical( const in IncidentLight directLight, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
	float dotNL = saturate( dot( geometryNormal, directLight.direction ) );
	vec3 irradiance = dotNL * directLight.color;
	#ifdef USE_CLEARCOAT
		float dotNLcc = saturate( dot( geometryClearcoatNormal, directLight.direction ) );
		vec3 ccIrradiance = dotNLcc * directLight.color;
		clearcoatSpecularDirect += ccIrradiance * BRDF_GGX_Clearcoat( directLight.direction, geometryViewDir, geometryClearcoatNormal, material );
	#endif
	#ifdef USE_SHEEN
		sheenSpecularDirect += irradiance * BRDF_Sheen( directLight.direction, geometryViewDir, geometryNormal, material.sheenColor, material.sheenRoughness );
	#endif
	reflectedLight.directSpecular += irradiance * BRDF_GGX( directLight.direction, geometryViewDir, geometryNormal, material );
	reflectedLight.directDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectDiffuse_Physical( const in vec3 irradiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight ) {
	reflectedLight.indirectDiffuse += irradiance * BRDF_Lambert( material.diffuseColor );
}
void RE_IndirectSpecular_Physical( const in vec3 radiance, const in vec3 irradiance, const in vec3 clearcoatRadiance, const in vec3 geometryPosition, const in vec3 geometryNormal, const in vec3 geometryViewDir, const in vec3 geometryClearcoatNormal, const in PhysicalMaterial material, inout ReflectedLight reflectedLight) {
	#ifdef USE_CLEARCOAT
		clearcoatSpecularIndirect += clearcoatRadiance * EnvironmentBRDF( geometryClearcoatNormal, geometryViewDir, material.clearcoatF0, material.clearcoatF90, material.clearcoatRoughness );
	#endif
	#ifdef USE_SHEEN
		sheenSpecularIndirect += irradiance * material.sheenColor * IBLSheenBRDF( geometryNormal, geometryViewDir, material.sheenRoughness );
	#endif
	vec3 singleScattering = vec3( 0.0 );
	vec3 multiScattering = vec3( 0.0 );
	vec3 cosineWeightedIrradiance = irradiance * RECIPROCAL_PI;
	#ifdef USE_IRIDESCENCE
		computeMultiscatteringIridescence( geometryNormal, geometryViewDir, material.specularColor, material.specularF90, material.iridescence, material.iridescenceFresnel, material.roughness, singleScattering, multiScattering );
	#else
		computeMultiscattering( geometryNormal, geometryViewDir, material.specularColor, material.specularF90, material.roughness, singleScattering, multiScattering );
	#endif
	vec3 totalScattering = singleScattering + multiScattering;
	vec3 diffuse = material.diffuseColor * ( 1.0 - max( max( totalScattering.r, totalScattering.g ), totalScattering.b ) );
	reflectedLight.indirectSpecular += radiance * singleScattering;
	reflectedLight.indirectSpecular += multiScattering * cosineWeightedIrradiance;
	reflectedLight.indirectDiffuse += diffuse * cosineWeightedIrradiance;
}
#define RE_Direct				RE_Direct_Physical
#define RE_Direct_RectArea		RE_Direct_RectArea_Physical
#define RE_IndirectDiffuse		RE_IndirectDiffuse_Physical
#define RE_IndirectSpecular		RE_IndirectSpecular_Physical
float computeSpecularOcclusion( const in float dotNV, const in float ambientOcclusion, const in float roughness ) {
	return saturate( pow( dotNV + ambientOcclusion, exp2( - 16.0 * roughness - 1.0 ) ) - 1.0 + ambientOcclusion );
}`,sI=`
vec3 geometryPosition = - vViewPosition;
vec3 geometryNormal = normal;
vec3 geometryViewDir = ( isOrthographic ) ? vec3( 0, 0, 1 ) : normalize( vViewPosition );
vec3 geometryClearcoatNormal = vec3( 0.0 );
#ifdef USE_CLEARCOAT
	geometryClearcoatNormal = clearcoatNormal;
#endif
#ifdef USE_IRIDESCENCE
	float dotNVi = saturate( dot( normal, geometryViewDir ) );
	if ( material.iridescenceThickness == 0.0 ) {
		material.iridescence = 0.0;
	} else {
		material.iridescence = saturate( material.iridescence );
	}
	if ( material.iridescence > 0.0 ) {
		material.iridescenceFresnel = evalIridescence( 1.0, material.iridescenceIOR, dotNVi, material.iridescenceThickness, material.specularColor );
		material.iridescenceF0 = Schlick_to_F0( material.iridescenceFresnel, 1.0, dotNVi );
	}
#endif
IncidentLight directLight;
#if ( NUM_POINT_LIGHTS > 0 ) && defined( RE_Direct )
	PointLight pointLight;
	#if defined( USE_SHADOWMAP ) && NUM_POINT_LIGHT_SHADOWS > 0
	PointLightShadow pointLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_POINT_LIGHTS; i ++ ) {
		pointLight = pointLights[ i ];
		getPointLightInfo( pointLight, geometryPosition, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_POINT_LIGHT_SHADOWS )
		pointLightShadow = pointLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getPointShadow( pointShadowMap[ i ], pointLightShadow.shadowMapSize, pointLightShadow.shadowIntensity, pointLightShadow.shadowBias, pointLightShadow.shadowRadius, vPointShadowCoord[ i ], pointLightShadow.shadowCameraNear, pointLightShadow.shadowCameraFar ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_SPOT_LIGHTS > 0 ) && defined( RE_Direct )
	SpotLight spotLight;
	vec4 spotColor;
	vec3 spotLightCoord;
	bool inSpotLightMap;
	#if defined( USE_SHADOWMAP ) && NUM_SPOT_LIGHT_SHADOWS > 0
	SpotLightShadow spotLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHTS; i ++ ) {
		spotLight = spotLights[ i ];
		getSpotLightInfo( spotLight, geometryPosition, directLight );
		#if ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS )
		#define SPOT_LIGHT_MAP_INDEX UNROLLED_LOOP_INDEX
		#elif ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
		#define SPOT_LIGHT_MAP_INDEX NUM_SPOT_LIGHT_MAPS
		#else
		#define SPOT_LIGHT_MAP_INDEX ( UNROLLED_LOOP_INDEX - NUM_SPOT_LIGHT_SHADOWS + NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS )
		#endif
		#if ( SPOT_LIGHT_MAP_INDEX < NUM_SPOT_LIGHT_MAPS )
			spotLightCoord = vSpotLightCoord[ i ].xyz / vSpotLightCoord[ i ].w;
			inSpotLightMap = all( lessThan( abs( spotLightCoord * 2. - 1. ), vec3( 1.0 ) ) );
			spotColor = texture2D( spotLightMap[ SPOT_LIGHT_MAP_INDEX ], spotLightCoord.xy );
			directLight.color = inSpotLightMap ? directLight.color * spotColor.rgb : directLight.color;
		#endif
		#undef SPOT_LIGHT_MAP_INDEX
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
		spotLightShadow = spotLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getShadow( spotShadowMap[ i ], spotLightShadow.shadowMapSize, spotLightShadow.shadowIntensity, spotLightShadow.shadowBias, spotLightShadow.shadowRadius, vSpotLightCoord[ i ] ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_DIR_LIGHTS > 0 ) && defined( RE_Direct )
	DirectionalLight directionalLight;
	#if defined( USE_SHADOWMAP ) && NUM_DIR_LIGHT_SHADOWS > 0
	DirectionalLightShadow directionalLightShadow;
	#endif
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_DIR_LIGHTS; i ++ ) {
		directionalLight = directionalLights[ i ];
		getDirectionalLightInfo( directionalLight, directLight );
		#if defined( USE_SHADOWMAP ) && ( UNROLLED_LOOP_INDEX < NUM_DIR_LIGHT_SHADOWS )
		directionalLightShadow = directionalLightShadows[ i ];
		directLight.color *= ( directLight.visible && receiveShadow ) ? getShadow( directionalShadowMap[ i ], directionalLightShadow.shadowMapSize, directionalLightShadow.shadowIntensity, directionalLightShadow.shadowBias, directionalLightShadow.shadowRadius, vDirectionalShadowCoord[ i ] ) : 1.0;
		#endif
		RE_Direct( directLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if ( NUM_RECT_AREA_LIGHTS > 0 ) && defined( RE_Direct_RectArea )
	RectAreaLight rectAreaLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_RECT_AREA_LIGHTS; i ++ ) {
		rectAreaLight = rectAreaLights[ i ];
		RE_Direct_RectArea( rectAreaLight, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
	}
	#pragma unroll_loop_end
#endif
#if defined( RE_IndirectDiffuse )
	vec3 iblIrradiance = vec3( 0.0 );
	vec3 irradiance = getAmbientLightIrradiance( ambientLightColor );
	#if defined( USE_LIGHT_PROBES )
		irradiance += getLightProbeIrradiance( lightProbe, geometryNormal );
	#endif
	#if ( NUM_HEMI_LIGHTS > 0 )
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_HEMI_LIGHTS; i ++ ) {
			irradiance += getHemisphereLightIrradiance( hemisphereLights[ i ], geometryNormal );
		}
		#pragma unroll_loop_end
	#endif
#endif
#if defined( RE_IndirectSpecular )
	vec3 radiance = vec3( 0.0 );
	vec3 clearcoatRadiance = vec3( 0.0 );
#endif`,aI=`#if defined( RE_IndirectDiffuse )
	#ifdef USE_LIGHTMAP
		vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
		vec3 lightMapIrradiance = lightMapTexel.rgb * lightMapIntensity;
		irradiance += lightMapIrradiance;
	#endif
	#if defined( USE_ENVMAP ) && defined( STANDARD ) && defined( ENVMAP_TYPE_CUBE_UV )
		iblIrradiance += getIBLIrradiance( geometryNormal );
	#endif
#endif
#if defined( USE_ENVMAP ) && defined( RE_IndirectSpecular )
	#ifdef USE_ANISOTROPY
		radiance += getIBLAnisotropyRadiance( geometryViewDir, geometryNormal, material.roughness, material.anisotropyB, material.anisotropy );
	#else
		radiance += getIBLRadiance( geometryViewDir, geometryNormal, material.roughness );
	#endif
	#ifdef USE_CLEARCOAT
		clearcoatRadiance += getIBLRadiance( geometryViewDir, geometryClearcoatNormal, material.clearcoatRoughness );
	#endif
#endif`,cI=`#if defined( RE_IndirectDiffuse )
	RE_IndirectDiffuse( irradiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif
#if defined( RE_IndirectSpecular )
	RE_IndirectSpecular( radiance, iblIrradiance, clearcoatRadiance, geometryPosition, geometryNormal, geometryViewDir, geometryClearcoatNormal, material, reflectedLight );
#endif`,lI=`#if defined( USE_LOGDEPTHBUF )
	gl_FragDepth = vIsPerspective == 0.0 ? gl_FragCoord.z : log2( vFragDepth ) * logDepthBufFC * 0.5;
#endif`,uI=`#if defined( USE_LOGDEPTHBUF )
	uniform float logDepthBufFC;
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,dI=`#ifdef USE_LOGDEPTHBUF
	varying float vFragDepth;
	varying float vIsPerspective;
#endif`,fI=`#ifdef USE_LOGDEPTHBUF
	vFragDepth = 1.0 + gl_Position.w;
	vIsPerspective = float( isPerspectiveMatrix( projectionMatrix ) );
#endif`,hI=`#ifdef USE_MAP
	vec4 sampledDiffuseColor = texture2D( map, vMapUv );
	#ifdef DECODE_VIDEO_TEXTURE
		sampledDiffuseColor = vec4( mix( pow( sampledDiffuseColor.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), sampledDiffuseColor.rgb * 0.0773993808, vec3( lessThanEqual( sampledDiffuseColor.rgb, vec3( 0.04045 ) ) ) ), sampledDiffuseColor.w );
	
	#endif
	diffuseColor *= sampledDiffuseColor;
#endif`,pI=`#ifdef USE_MAP
	uniform sampler2D map;
#endif`,mI=`#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
	#if defined( USE_POINTS_UV )
		vec2 uv = vUv;
	#else
		vec2 uv = ( uvTransform * vec3( gl_PointCoord.x, 1.0 - gl_PointCoord.y, 1 ) ).xy;
	#endif
#endif
#ifdef USE_MAP
	diffuseColor *= texture2D( map, uv );
#endif
#ifdef USE_ALPHAMAP
	diffuseColor.a *= texture2D( alphaMap, uv ).g;
#endif`,gI=`#if defined( USE_POINTS_UV )
	varying vec2 vUv;
#else
	#if defined( USE_MAP ) || defined( USE_ALPHAMAP )
		uniform mat3 uvTransform;
	#endif
#endif
#ifdef USE_MAP
	uniform sampler2D map;
#endif
#ifdef USE_ALPHAMAP
	uniform sampler2D alphaMap;
#endif`,vI=`float metalnessFactor = metalness;
#ifdef USE_METALNESSMAP
	vec4 texelMetalness = texture2D( metalnessMap, vMetalnessMapUv );
	metalnessFactor *= texelMetalness.b;
#endif`,yI=`#ifdef USE_METALNESSMAP
	uniform sampler2D metalnessMap;
#endif`,_I=`#ifdef USE_INSTANCING_MORPH
	float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	float morphTargetBaseInfluence = texelFetch( morphTexture, ivec2( 0, gl_InstanceID ), 0 ).r;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		morphTargetInfluences[i] =  texelFetch( morphTexture, ivec2( i + 1, gl_InstanceID ), 0 ).r;
	}
#endif`,xI=`#if defined( USE_MORPHCOLORS )
	vColor *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		#if defined( USE_COLOR_ALPHA )
			if ( morphTargetInfluences[ i ] != 0.0 ) vColor += getMorph( gl_VertexID, i, 2 ) * morphTargetInfluences[ i ];
		#elif defined( USE_COLOR )
			if ( morphTargetInfluences[ i ] != 0.0 ) vColor += getMorph( gl_VertexID, i, 2 ).rgb * morphTargetInfluences[ i ];
		#endif
	}
#endif`,EI=`#ifdef USE_MORPHNORMALS
	objectNormal *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) objectNormal += getMorph( gl_VertexID, i, 1 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,SI=`#ifdef USE_MORPHTARGETS
	#ifndef USE_INSTANCING_MORPH
		uniform float morphTargetBaseInfluence;
		uniform float morphTargetInfluences[ MORPHTARGETS_COUNT ];
	#endif
	uniform sampler2DArray morphTargetsTexture;
	uniform ivec2 morphTargetsTextureSize;
	vec4 getMorph( const in int vertexIndex, const in int morphTargetIndex, const in int offset ) {
		int texelIndex = vertexIndex * MORPHTARGETS_TEXTURE_STRIDE + offset;
		int y = texelIndex / morphTargetsTextureSize.x;
		int x = texelIndex - y * morphTargetsTextureSize.x;
		ivec3 morphUV = ivec3( x, y, morphTargetIndex );
		return texelFetch( morphTargetsTexture, morphUV, 0 );
	}
#endif`,bI=`#ifdef USE_MORPHTARGETS
	transformed *= morphTargetBaseInfluence;
	for ( int i = 0; i < MORPHTARGETS_COUNT; i ++ ) {
		if ( morphTargetInfluences[ i ] != 0.0 ) transformed += getMorph( gl_VertexID, i, 0 ).xyz * morphTargetInfluences[ i ];
	}
#endif`,MI=`float faceDirection = gl_FrontFacing ? 1.0 : - 1.0;
#ifdef FLAT_SHADED
	vec3 fdx = dFdx( vViewPosition );
	vec3 fdy = dFdy( vViewPosition );
	vec3 normal = normalize( cross( fdx, fdy ) );
#else
	vec3 normal = normalize( vNormal );
	#ifdef DOUBLE_SIDED
		normal *= faceDirection;
	#endif
#endif
#if defined( USE_NORMALMAP_TANGENTSPACE ) || defined( USE_CLEARCOAT_NORMALMAP ) || defined( USE_ANISOTROPY )
	#ifdef USE_TANGENT
		mat3 tbn = mat3( normalize( vTangent ), normalize( vBitangent ), normal );
	#else
		mat3 tbn = getTangentFrame( - vViewPosition, normal,
		#if defined( USE_NORMALMAP )
			vNormalMapUv
		#elif defined( USE_CLEARCOAT_NORMALMAP )
			vClearcoatNormalMapUv
		#else
			vUv
		#endif
		);
	#endif
	#if defined( DOUBLE_SIDED ) && ! defined( FLAT_SHADED )
		tbn[0] *= faceDirection;
		tbn[1] *= faceDirection;
	#endif
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	#ifdef USE_TANGENT
		mat3 tbn2 = mat3( normalize( vTangent ), normalize( vBitangent ), normal );
	#else
		mat3 tbn2 = getTangentFrame( - vViewPosition, normal, vClearcoatNormalMapUv );
	#endif
	#if defined( DOUBLE_SIDED ) && ! defined( FLAT_SHADED )
		tbn2[0] *= faceDirection;
		tbn2[1] *= faceDirection;
	#endif
#endif
vec3 nonPerturbedNormal = normal;`,wI=`#ifdef USE_NORMALMAP_OBJECTSPACE
	normal = texture2D( normalMap, vNormalMapUv ).xyz * 2.0 - 1.0;
	#ifdef FLIP_SIDED
		normal = - normal;
	#endif
	#ifdef DOUBLE_SIDED
		normal = normal * faceDirection;
	#endif
	normal = normalize( normalMatrix * normal );
#elif defined( USE_NORMALMAP_TANGENTSPACE )
	vec3 mapN = texture2D( normalMap, vNormalMapUv ).xyz * 2.0 - 1.0;
	mapN.xy *= normalScale;
	normal = normalize( tbn * mapN );
#elif defined( USE_BUMPMAP )
	normal = perturbNormalArb( - vViewPosition, normal, dHdxy_fwd(), faceDirection );
#endif`,TI=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,CI=`#ifndef FLAT_SHADED
	varying vec3 vNormal;
	#ifdef USE_TANGENT
		varying vec3 vTangent;
		varying vec3 vBitangent;
	#endif
#endif`,II=`#ifndef FLAT_SHADED
	vNormal = normalize( transformedNormal );
	#ifdef USE_TANGENT
		vTangent = normalize( transformedTangent );
		vBitangent = normalize( cross( vNormal, vTangent ) * tangent.w );
	#endif
#endif`,AI=`#ifdef USE_NORMALMAP
	uniform sampler2D normalMap;
	uniform vec2 normalScale;
#endif
#ifdef USE_NORMALMAP_OBJECTSPACE
	uniform mat3 normalMatrix;
#endif
#if ! defined ( USE_TANGENT ) && ( defined ( USE_NORMALMAP_TANGENTSPACE ) || defined ( USE_CLEARCOAT_NORMALMAP ) || defined( USE_ANISOTROPY ) )
	mat3 getTangentFrame( vec3 eye_pos, vec3 surf_norm, vec2 uv ) {
		vec3 q0 = dFdx( eye_pos.xyz );
		vec3 q1 = dFdy( eye_pos.xyz );
		vec2 st0 = dFdx( uv.st );
		vec2 st1 = dFdy( uv.st );
		vec3 N = surf_norm;
		vec3 q1perp = cross( q1, N );
		vec3 q0perp = cross( N, q0 );
		vec3 T = q1perp * st0.x + q0perp * st1.x;
		vec3 B = q1perp * st0.y + q0perp * st1.y;
		float det = max( dot( T, T ), dot( B, B ) );
		float scale = ( det == 0.0 ) ? 0.0 : inversesqrt( det );
		return mat3( T * scale, B * scale, N );
	}
#endif`,DI=`#ifdef USE_CLEARCOAT
	vec3 clearcoatNormal = nonPerturbedNormal;
#endif`,RI=`#ifdef USE_CLEARCOAT_NORMALMAP
	vec3 clearcoatMapN = texture2D( clearcoatNormalMap, vClearcoatNormalMapUv ).xyz * 2.0 - 1.0;
	clearcoatMapN.xy *= clearcoatNormalScale;
	clearcoatNormal = normalize( tbn2 * clearcoatMapN );
#endif`,NI=`#ifdef USE_CLEARCOATMAP
	uniform sampler2D clearcoatMap;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform sampler2D clearcoatNormalMap;
	uniform vec2 clearcoatNormalScale;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform sampler2D clearcoatRoughnessMap;
#endif`,PI=`#ifdef USE_IRIDESCENCEMAP
	uniform sampler2D iridescenceMap;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform sampler2D iridescenceThicknessMap;
#endif`,LI=`#ifdef OPAQUE
diffuseColor.a = 1.0;
#endif
#ifdef USE_TRANSMISSION
diffuseColor.a *= material.transmissionAlpha;
#endif
gl_FragColor = vec4( outgoingLight, diffuseColor.a );`,OI=`vec3 packNormalToRGB( const in vec3 normal ) {
	return normalize( normal ) * 0.5 + 0.5;
}
vec3 unpackRGBToNormal( const in vec3 rgb ) {
	return 2.0 * rgb.xyz - 1.0;
}
const float PackUpscale = 256. / 255.;const float UnpackDownscale = 255. / 256.;const float ShiftRight8 = 1. / 256.;
const float Inv255 = 1. / 255.;
const vec4 PackFactors = vec4( 1.0, 256.0, 256.0 * 256.0, 256.0 * 256.0 * 256.0 );
const vec2 UnpackFactors2 = vec2( UnpackDownscale, 1.0 / PackFactors.g );
const vec3 UnpackFactors3 = vec3( UnpackDownscale / PackFactors.rg, 1.0 / PackFactors.b );
const vec4 UnpackFactors4 = vec4( UnpackDownscale / PackFactors.rgb, 1.0 / PackFactors.a );
vec4 packDepthToRGBA( const in float v ) {
	if( v <= 0.0 )
		return vec4( 0., 0., 0., 0. );
	if( v >= 1.0 )
		return vec4( 1., 1., 1., 1. );
	float vuf;
	float af = modf( v * PackFactors.a, vuf );
	float bf = modf( vuf * ShiftRight8, vuf );
	float gf = modf( vuf * ShiftRight8, vuf );
	return vec4( vuf * Inv255, gf * PackUpscale, bf * PackUpscale, af );
}
vec3 packDepthToRGB( const in float v ) {
	if( v <= 0.0 )
		return vec3( 0., 0., 0. );
	if( v >= 1.0 )
		return vec3( 1., 1., 1. );
	float vuf;
	float bf = modf( v * PackFactors.b, vuf );
	float gf = modf( vuf * ShiftRight8, vuf );
	return vec3( vuf * Inv255, gf * PackUpscale, bf );
}
vec2 packDepthToRG( const in float v ) {
	if( v <= 0.0 )
		return vec2( 0., 0. );
	if( v >= 1.0 )
		return vec2( 1., 1. );
	float vuf;
	float gf = modf( v * 256., vuf );
	return vec2( vuf * Inv255, gf );
}
float unpackRGBAToDepth( const in vec4 v ) {
	return dot( v, UnpackFactors4 );
}
float unpackRGBToDepth( const in vec3 v ) {
	return dot( v, UnpackFactors3 );
}
float unpackRGToDepth( const in vec2 v ) {
	return v.r * UnpackFactors2.r + v.g * UnpackFactors2.g;
}
vec4 pack2HalfToRGBA( const in vec2 v ) {
	vec4 r = vec4( v.x, fract( v.x * 255.0 ), v.y, fract( v.y * 255.0 ) );
	return vec4( r.x - r.y / 255.0, r.y, r.z - r.w / 255.0, r.w );
}
vec2 unpackRGBATo2Half( const in vec4 v ) {
	return vec2( v.x + ( v.y / 255.0 ), v.z + ( v.w / 255.0 ) );
}
float viewZToOrthographicDepth( const in float viewZ, const in float near, const in float far ) {
	return ( viewZ + near ) / ( near - far );
}
float orthographicDepthToViewZ( const in float depth, const in float near, const in float far ) {
	return depth * ( near - far ) - near;
}
float viewZToPerspectiveDepth( const in float viewZ, const in float near, const in float far ) {
	return ( ( near + viewZ ) * far ) / ( ( far - near ) * viewZ );
}
float perspectiveDepthToViewZ( const in float depth, const in float near, const in float far ) {
	return ( near * far ) / ( ( far - near ) * depth - far );
}`,kI=`#ifdef PREMULTIPLIED_ALPHA
	gl_FragColor.rgb *= gl_FragColor.a;
#endif`,FI=`vec4 mvPosition = vec4( transformed, 1.0 );
#ifdef USE_BATCHING
	mvPosition = batchingMatrix * mvPosition;
#endif
#ifdef USE_INSTANCING
	mvPosition = instanceMatrix * mvPosition;
#endif
mvPosition = modelViewMatrix * mvPosition;
gl_Position = projectionMatrix * mvPosition;`,UI=`#ifdef DITHERING
	gl_FragColor.rgb = dithering( gl_FragColor.rgb );
#endif`,BI=`#ifdef DITHERING
	vec3 dithering( vec3 color ) {
		float grid_position = rand( gl_FragCoord.xy );
		vec3 dither_shift_RGB = vec3( 0.25 / 255.0, -0.25 / 255.0, 0.25 / 255.0 );
		dither_shift_RGB = mix( 2.0 * dither_shift_RGB, -2.0 * dither_shift_RGB, grid_position );
		return color + dither_shift_RGB;
	}
#endif`,HI=`float roughnessFactor = roughness;
#ifdef USE_ROUGHNESSMAP
	vec4 texelRoughness = texture2D( roughnessMap, vRoughnessMapUv );
	roughnessFactor *= texelRoughness.g;
#endif`,VI=`#ifdef USE_ROUGHNESSMAP
	uniform sampler2D roughnessMap;
#endif`,zI=`#if NUM_SPOT_LIGHT_COORDS > 0
	varying vec4 vSpotLightCoord[ NUM_SPOT_LIGHT_COORDS ];
#endif
#if NUM_SPOT_LIGHT_MAPS > 0
	uniform sampler2D spotLightMap[ NUM_SPOT_LIGHT_MAPS ];
#endif
#ifdef USE_SHADOWMAP
	#if NUM_DIR_LIGHT_SHADOWS > 0
		uniform sampler2D directionalShadowMap[ NUM_DIR_LIGHT_SHADOWS ];
		varying vec4 vDirectionalShadowCoord[ NUM_DIR_LIGHT_SHADOWS ];
		struct DirectionalLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform DirectionalLightShadow directionalLightShadows[ NUM_DIR_LIGHT_SHADOWS ];
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
		uniform sampler2D spotShadowMap[ NUM_SPOT_LIGHT_SHADOWS ];
		struct SpotLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SpotLightShadow spotLightShadows[ NUM_SPOT_LIGHT_SHADOWS ];
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		uniform sampler2D pointShadowMap[ NUM_POINT_LIGHT_SHADOWS ];
		varying vec4 vPointShadowCoord[ NUM_POINT_LIGHT_SHADOWS ];
		struct PointLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
			float shadowCameraNear;
			float shadowCameraFar;
		};
		uniform PointLightShadow pointLightShadows[ NUM_POINT_LIGHT_SHADOWS ];
	#endif
	float texture2DCompare( sampler2D depths, vec2 uv, float compare ) {
		return step( compare, unpackRGBAToDepth( texture2D( depths, uv ) ) );
	}
	vec2 texture2DDistribution( sampler2D shadow, vec2 uv ) {
		return unpackRGBATo2Half( texture2D( shadow, uv ) );
	}
	float VSMShadow (sampler2D shadow, vec2 uv, float compare ){
		float occlusion = 1.0;
		vec2 distribution = texture2DDistribution( shadow, uv );
		float hard_shadow = step( compare , distribution.x );
		if (hard_shadow != 1.0 ) {
			float distance = compare - distribution.x ;
			float variance = max( 0.00000, distribution.y * distribution.y );
			float softness_probability = variance / (variance + distance * distance );			softness_probability = clamp( ( softness_probability - 0.3 ) / ( 0.95 - 0.3 ), 0.0, 1.0 );			occlusion = clamp( max( hard_shadow, softness_probability ), 0.0, 1.0 );
		}
		return occlusion;
	}
	float getShadow( sampler2D shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord ) {
		float shadow = 1.0;
		shadowCoord.xyz /= shadowCoord.w;
		shadowCoord.z += shadowBias;
		bool inFrustum = shadowCoord.x >= 0.0 && shadowCoord.x <= 1.0 && shadowCoord.y >= 0.0 && shadowCoord.y <= 1.0;
		bool frustumTest = inFrustum && shadowCoord.z <= 1.0;
		if ( frustumTest ) {
		#if defined( SHADOWMAP_TYPE_PCF )
			vec2 texelSize = vec2( 1.0 ) / shadowMapSize;
			float dx0 = - texelSize.x * shadowRadius;
			float dy0 = - texelSize.y * shadowRadius;
			float dx1 = + texelSize.x * shadowRadius;
			float dy1 = + texelSize.y * shadowRadius;
			float dx2 = dx0 / 2.0;
			float dy2 = dy0 / 2.0;
			float dx3 = dx1 / 2.0;
			float dy3 = dy1 / 2.0;
			shadow = (
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx0, dy0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( 0.0, dy0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx1, dy0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx2, dy2 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( 0.0, dy2 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx3, dy2 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx0, 0.0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx2, 0.0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy, shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx3, 0.0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx1, 0.0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx2, dy3 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( 0.0, dy3 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx3, dy3 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx0, dy1 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( 0.0, dy1 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, shadowCoord.xy + vec2( dx1, dy1 ), shadowCoord.z )
			) * ( 1.0 / 17.0 );
		#elif defined( SHADOWMAP_TYPE_PCF_SOFT )
			vec2 texelSize = vec2( 1.0 ) / shadowMapSize;
			float dx = texelSize.x;
			float dy = texelSize.y;
			vec2 uv = shadowCoord.xy;
			vec2 f = fract( uv * shadowMapSize + 0.5 );
			uv -= f * texelSize;
			shadow = (
				texture2DCompare( shadowMap, uv, shadowCoord.z ) +
				texture2DCompare( shadowMap, uv + vec2( dx, 0.0 ), shadowCoord.z ) +
				texture2DCompare( shadowMap, uv + vec2( 0.0, dy ), shadowCoord.z ) +
				texture2DCompare( shadowMap, uv + texelSize, shadowCoord.z ) +
				mix( texture2DCompare( shadowMap, uv + vec2( -dx, 0.0 ), shadowCoord.z ),
					 texture2DCompare( shadowMap, uv + vec2( 2.0 * dx, 0.0 ), shadowCoord.z ),
					 f.x ) +
				mix( texture2DCompare( shadowMap, uv + vec2( -dx, dy ), shadowCoord.z ),
					 texture2DCompare( shadowMap, uv + vec2( 2.0 * dx, dy ), shadowCoord.z ),
					 f.x ) +
				mix( texture2DCompare( shadowMap, uv + vec2( 0.0, -dy ), shadowCoord.z ),
					 texture2DCompare( shadowMap, uv + vec2( 0.0, 2.0 * dy ), shadowCoord.z ),
					 f.y ) +
				mix( texture2DCompare( shadowMap, uv + vec2( dx, -dy ), shadowCoord.z ),
					 texture2DCompare( shadowMap, uv + vec2( dx, 2.0 * dy ), shadowCoord.z ),
					 f.y ) +
				mix( mix( texture2DCompare( shadowMap, uv + vec2( -dx, -dy ), shadowCoord.z ),
						  texture2DCompare( shadowMap, uv + vec2( 2.0 * dx, -dy ), shadowCoord.z ),
						  f.x ),
					 mix( texture2DCompare( shadowMap, uv + vec2( -dx, 2.0 * dy ), shadowCoord.z ),
						  texture2DCompare( shadowMap, uv + vec2( 2.0 * dx, 2.0 * dy ), shadowCoord.z ),
						  f.x ),
					 f.y )
			) * ( 1.0 / 9.0 );
		#elif defined( SHADOWMAP_TYPE_VSM )
			shadow = VSMShadow( shadowMap, shadowCoord.xy, shadowCoord.z );
		#else
			shadow = texture2DCompare( shadowMap, shadowCoord.xy, shadowCoord.z );
		#endif
		}
		return mix( 1.0, shadow, shadowIntensity );
	}
	vec2 cubeToUV( vec3 v, float texelSizeY ) {
		vec3 absV = abs( v );
		float scaleToCube = 1.0 / max( absV.x, max( absV.y, absV.z ) );
		absV *= scaleToCube;
		v *= scaleToCube * ( 1.0 - 2.0 * texelSizeY );
		vec2 planar = v.xy;
		float almostATexel = 1.5 * texelSizeY;
		float almostOne = 1.0 - almostATexel;
		if ( absV.z >= almostOne ) {
			if ( v.z > 0.0 )
				planar.x = 4.0 - v.x;
		} else if ( absV.x >= almostOne ) {
			float signX = sign( v.x );
			planar.x = v.z * signX + 2.0 * signX;
		} else if ( absV.y >= almostOne ) {
			float signY = sign( v.y );
			planar.x = v.x + 2.0 * signY + 2.0;
			planar.y = v.z * signY - 2.0;
		}
		return vec2( 0.125, 0.25 ) * planar + vec2( 0.375, 0.75 );
	}
	float getPointShadow( sampler2D shadowMap, vec2 shadowMapSize, float shadowIntensity, float shadowBias, float shadowRadius, vec4 shadowCoord, float shadowCameraNear, float shadowCameraFar ) {
		float shadow = 1.0;
		vec3 lightToPosition = shadowCoord.xyz;
		
		float lightToPositionLength = length( lightToPosition );
		if ( lightToPositionLength - shadowCameraFar <= 0.0 && lightToPositionLength - shadowCameraNear >= 0.0 ) {
			float dp = ( lightToPositionLength - shadowCameraNear ) / ( shadowCameraFar - shadowCameraNear );			dp += shadowBias;
			vec3 bd3D = normalize( lightToPosition );
			vec2 texelSize = vec2( 1.0 ) / ( shadowMapSize * vec2( 4.0, 2.0 ) );
			#if defined( SHADOWMAP_TYPE_PCF ) || defined( SHADOWMAP_TYPE_PCF_SOFT ) || defined( SHADOWMAP_TYPE_VSM )
				vec2 offset = vec2( - 1, 1 ) * shadowRadius * texelSize.y;
				shadow = (
					texture2DCompare( shadowMap, cubeToUV( bd3D + offset.xyy, texelSize.y ), dp ) +
					texture2DCompare( shadowMap, cubeToUV( bd3D + offset.yyy, texelSize.y ), dp ) +
					texture2DCompare( shadowMap, cubeToUV( bd3D + offset.xyx, texelSize.y ), dp ) +
					texture2DCompare( shadowMap, cubeToUV( bd3D + offset.yyx, texelSize.y ), dp ) +
					texture2DCompare( shadowMap, cubeToUV( bd3D, texelSize.y ), dp ) +
					texture2DCompare( shadowMap, cubeToUV( bd3D + offset.xxy, texelSize.y ), dp ) +
					texture2DCompare( shadowMap, cubeToUV( bd3D + offset.yxy, texelSize.y ), dp ) +
					texture2DCompare( shadowMap, cubeToUV( bd3D + offset.xxx, texelSize.y ), dp ) +
					texture2DCompare( shadowMap, cubeToUV( bd3D + offset.yxx, texelSize.y ), dp )
				) * ( 1.0 / 9.0 );
			#else
				shadow = texture2DCompare( shadowMap, cubeToUV( bd3D, texelSize.y ), dp );
			#endif
		}
		return mix( 1.0, shadow, shadowIntensity );
	}
#endif`,GI=`#if NUM_SPOT_LIGHT_COORDS > 0
	uniform mat4 spotLightMatrix[ NUM_SPOT_LIGHT_COORDS ];
	varying vec4 vSpotLightCoord[ NUM_SPOT_LIGHT_COORDS ];
#endif
#ifdef USE_SHADOWMAP
	#if NUM_DIR_LIGHT_SHADOWS > 0
		uniform mat4 directionalShadowMatrix[ NUM_DIR_LIGHT_SHADOWS ];
		varying vec4 vDirectionalShadowCoord[ NUM_DIR_LIGHT_SHADOWS ];
		struct DirectionalLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform DirectionalLightShadow directionalLightShadows[ NUM_DIR_LIGHT_SHADOWS ];
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
		struct SpotLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
		};
		uniform SpotLightShadow spotLightShadows[ NUM_SPOT_LIGHT_SHADOWS ];
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		uniform mat4 pointShadowMatrix[ NUM_POINT_LIGHT_SHADOWS ];
		varying vec4 vPointShadowCoord[ NUM_POINT_LIGHT_SHADOWS ];
		struct PointLightShadow {
			float shadowIntensity;
			float shadowBias;
			float shadowNormalBias;
			float shadowRadius;
			vec2 shadowMapSize;
			float shadowCameraNear;
			float shadowCameraFar;
		};
		uniform PointLightShadow pointLightShadows[ NUM_POINT_LIGHT_SHADOWS ];
	#endif
#endif`,jI=`#if ( defined( USE_SHADOWMAP ) && ( NUM_DIR_LIGHT_SHADOWS > 0 || NUM_POINT_LIGHT_SHADOWS > 0 ) ) || ( NUM_SPOT_LIGHT_COORDS > 0 )
	vec3 shadowWorldNormal = inverseTransformDirection( transformedNormal, viewMatrix );
	vec4 shadowWorldPosition;
#endif
#if defined( USE_SHADOWMAP )
	#if NUM_DIR_LIGHT_SHADOWS > 0
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_DIR_LIGHT_SHADOWS; i ++ ) {
			shadowWorldPosition = worldPosition + vec4( shadowWorldNormal * directionalLightShadows[ i ].shadowNormalBias, 0 );
			vDirectionalShadowCoord[ i ] = directionalShadowMatrix[ i ] * shadowWorldPosition;
		}
		#pragma unroll_loop_end
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
		#pragma unroll_loop_start
		for ( int i = 0; i < NUM_POINT_LIGHT_SHADOWS; i ++ ) {
			shadowWorldPosition = worldPosition + vec4( shadowWorldNormal * pointLightShadows[ i ].shadowNormalBias, 0 );
			vPointShadowCoord[ i ] = pointShadowMatrix[ i ] * shadowWorldPosition;
		}
		#pragma unroll_loop_end
	#endif
#endif
#if NUM_SPOT_LIGHT_COORDS > 0
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHT_COORDS; i ++ ) {
		shadowWorldPosition = worldPosition;
		#if ( defined( USE_SHADOWMAP ) && UNROLLED_LOOP_INDEX < NUM_SPOT_LIGHT_SHADOWS )
			shadowWorldPosition.xyz += shadowWorldNormal * spotLightShadows[ i ].shadowNormalBias;
		#endif
		vSpotLightCoord[ i ] = spotLightMatrix[ i ] * shadowWorldPosition;
	}
	#pragma unroll_loop_end
#endif`,WI=`float getShadowMask() {
	float shadow = 1.0;
	#ifdef USE_SHADOWMAP
	#if NUM_DIR_LIGHT_SHADOWS > 0
	DirectionalLightShadow directionalLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_DIR_LIGHT_SHADOWS; i ++ ) {
		directionalLight = directionalLightShadows[ i ];
		shadow *= receiveShadow ? getShadow( directionalShadowMap[ i ], directionalLight.shadowMapSize, directionalLight.shadowIntensity, directionalLight.shadowBias, directionalLight.shadowRadius, vDirectionalShadowCoord[ i ] ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_SPOT_LIGHT_SHADOWS > 0
	SpotLightShadow spotLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_SPOT_LIGHT_SHADOWS; i ++ ) {
		spotLight = spotLightShadows[ i ];
		shadow *= receiveShadow ? getShadow( spotShadowMap[ i ], spotLight.shadowMapSize, spotLight.shadowIntensity, spotLight.shadowBias, spotLight.shadowRadius, vSpotLightCoord[ i ] ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#if NUM_POINT_LIGHT_SHADOWS > 0
	PointLightShadow pointLight;
	#pragma unroll_loop_start
	for ( int i = 0; i < NUM_POINT_LIGHT_SHADOWS; i ++ ) {
		pointLight = pointLightShadows[ i ];
		shadow *= receiveShadow ? getPointShadow( pointShadowMap[ i ], pointLight.shadowMapSize, pointLight.shadowIntensity, pointLight.shadowBias, pointLight.shadowRadius, vPointShadowCoord[ i ], pointLight.shadowCameraNear, pointLight.shadowCameraFar ) : 1.0;
	}
	#pragma unroll_loop_end
	#endif
	#endif
	return shadow;
}`,$I=`#ifdef USE_SKINNING
	mat4 boneMatX = getBoneMatrix( skinIndex.x );
	mat4 boneMatY = getBoneMatrix( skinIndex.y );
	mat4 boneMatZ = getBoneMatrix( skinIndex.z );
	mat4 boneMatW = getBoneMatrix( skinIndex.w );
#endif`,qI=`#ifdef USE_SKINNING
	uniform mat4 bindMatrix;
	uniform mat4 bindMatrixInverse;
	uniform highp sampler2D boneTexture;
	mat4 getBoneMatrix( const in float i ) {
		int size = textureSize( boneTexture, 0 ).x;
		int j = int( i ) * 4;
		int x = j % size;
		int y = j / size;
		vec4 v1 = texelFetch( boneTexture, ivec2( x, y ), 0 );
		vec4 v2 = texelFetch( boneTexture, ivec2( x + 1, y ), 0 );
		vec4 v3 = texelFetch( boneTexture, ivec2( x + 2, y ), 0 );
		vec4 v4 = texelFetch( boneTexture, ivec2( x + 3, y ), 0 );
		return mat4( v1, v2, v3, v4 );
	}
#endif`,XI=`#ifdef USE_SKINNING
	vec4 skinVertex = bindMatrix * vec4( transformed, 1.0 );
	vec4 skinned = vec4( 0.0 );
	skinned += boneMatX * skinVertex * skinWeight.x;
	skinned += boneMatY * skinVertex * skinWeight.y;
	skinned += boneMatZ * skinVertex * skinWeight.z;
	skinned += boneMatW * skinVertex * skinWeight.w;
	transformed = ( bindMatrixInverse * skinned ).xyz;
#endif`,YI=`#ifdef USE_SKINNING
	mat4 skinMatrix = mat4( 0.0 );
	skinMatrix += skinWeight.x * boneMatX;
	skinMatrix += skinWeight.y * boneMatY;
	skinMatrix += skinWeight.z * boneMatZ;
	skinMatrix += skinWeight.w * boneMatW;
	skinMatrix = bindMatrixInverse * skinMatrix * bindMatrix;
	objectNormal = vec4( skinMatrix * vec4( objectNormal, 0.0 ) ).xyz;
	#ifdef USE_TANGENT
		objectTangent = vec4( skinMatrix * vec4( objectTangent, 0.0 ) ).xyz;
	#endif
#endif`,ZI=`float specularStrength;
#ifdef USE_SPECULARMAP
	vec4 texelSpecular = texture2D( specularMap, vSpecularMapUv );
	specularStrength = texelSpecular.r;
#else
	specularStrength = 1.0;
#endif`,KI=`#ifdef USE_SPECULARMAP
	uniform sampler2D specularMap;
#endif`,JI=`#if defined( TONE_MAPPING )
	gl_FragColor.rgb = toneMapping( gl_FragColor.rgb );
#endif`,QI=`#ifndef saturate
#define saturate( a ) clamp( a, 0.0, 1.0 )
#endif
uniform float toneMappingExposure;
vec3 LinearToneMapping( vec3 color ) {
	return saturate( toneMappingExposure * color );
}
vec3 ReinhardToneMapping( vec3 color ) {
	color *= toneMappingExposure;
	return saturate( color / ( vec3( 1.0 ) + color ) );
}
vec3 CineonToneMapping( vec3 color ) {
	color *= toneMappingExposure;
	color = max( vec3( 0.0 ), color - 0.004 );
	return pow( ( color * ( 6.2 * color + 0.5 ) ) / ( color * ( 6.2 * color + 1.7 ) + 0.06 ), vec3( 2.2 ) );
}
vec3 RRTAndODTFit( vec3 v ) {
	vec3 a = v * ( v + 0.0245786 ) - 0.000090537;
	vec3 b = v * ( 0.983729 * v + 0.4329510 ) + 0.238081;
	return a / b;
}
vec3 ACESFilmicToneMapping( vec3 color ) {
	const mat3 ACESInputMat = mat3(
		vec3( 0.59719, 0.07600, 0.02840 ),		vec3( 0.35458, 0.90834, 0.13383 ),
		vec3( 0.04823, 0.01566, 0.83777 )
	);
	const mat3 ACESOutputMat = mat3(
		vec3(  1.60475, -0.10208, -0.00327 ),		vec3( -0.53108,  1.10813, -0.07276 ),
		vec3( -0.07367, -0.00605,  1.07602 )
	);
	color *= toneMappingExposure / 0.6;
	color = ACESInputMat * color;
	color = RRTAndODTFit( color );
	color = ACESOutputMat * color;
	return saturate( color );
}
const mat3 LINEAR_REC2020_TO_LINEAR_SRGB = mat3(
	vec3( 1.6605, - 0.1246, - 0.0182 ),
	vec3( - 0.5876, 1.1329, - 0.1006 ),
	vec3( - 0.0728, - 0.0083, 1.1187 )
);
const mat3 LINEAR_SRGB_TO_LINEAR_REC2020 = mat3(
	vec3( 0.6274, 0.0691, 0.0164 ),
	vec3( 0.3293, 0.9195, 0.0880 ),
	vec3( 0.0433, 0.0113, 0.8956 )
);
vec3 agxDefaultContrastApprox( vec3 x ) {
	vec3 x2 = x * x;
	vec3 x4 = x2 * x2;
	return + 15.5 * x4 * x2
		- 40.14 * x4 * x
		+ 31.96 * x4
		- 6.868 * x2 * x
		+ 0.4298 * x2
		+ 0.1191 * x
		- 0.00232;
}
vec3 AgXToneMapping( vec3 color ) {
	const mat3 AgXInsetMatrix = mat3(
		vec3( 0.856627153315983, 0.137318972929847, 0.11189821299995 ),
		vec3( 0.0951212405381588, 0.761241990602591, 0.0767994186031903 ),
		vec3( 0.0482516061458583, 0.101439036467562, 0.811302368396859 )
	);
	const mat3 AgXOutsetMatrix = mat3(
		vec3( 1.1271005818144368, - 0.1413297634984383, - 0.14132976349843826 ),
		vec3( - 0.11060664309660323, 1.157823702216272, - 0.11060664309660294 ),
		vec3( - 0.016493938717834573, - 0.016493938717834257, 1.2519364065950405 )
	);
	const float AgxMinEv = - 12.47393;	const float AgxMaxEv = 4.026069;
	color *= toneMappingExposure;
	color = LINEAR_SRGB_TO_LINEAR_REC2020 * color;
	color = AgXInsetMatrix * color;
	color = max( color, 1e-10 );	color = log2( color );
	color = ( color - AgxMinEv ) / ( AgxMaxEv - AgxMinEv );
	color = clamp( color, 0.0, 1.0 );
	color = agxDefaultContrastApprox( color );
	color = AgXOutsetMatrix * color;
	color = pow( max( vec3( 0.0 ), color ), vec3( 2.2 ) );
	color = LINEAR_REC2020_TO_LINEAR_SRGB * color;
	color = clamp( color, 0.0, 1.0 );
	return color;
}
vec3 NeutralToneMapping( vec3 color ) {
	const float StartCompression = 0.8 - 0.04;
	const float Desaturation = 0.15;
	color *= toneMappingExposure;
	float x = min( color.r, min( color.g, color.b ) );
	float offset = x < 0.08 ? x - 6.25 * x * x : 0.04;
	color -= offset;
	float peak = max( color.r, max( color.g, color.b ) );
	if ( peak < StartCompression ) return color;
	float d = 1. - StartCompression;
	float newPeak = 1. - d * d / ( peak + d - StartCompression );
	color *= newPeak / peak;
	float g = 1. - 1. / ( Desaturation * ( peak - newPeak ) + 1. );
	return mix( color, vec3( newPeak ), g );
}
vec3 CustomToneMapping( vec3 color ) { return color; }`,eA=`#ifdef USE_TRANSMISSION
	material.transmission = transmission;
	material.transmissionAlpha = 1.0;
	material.thickness = thickness;
	material.attenuationDistance = attenuationDistance;
	material.attenuationColor = attenuationColor;
	#ifdef USE_TRANSMISSIONMAP
		material.transmission *= texture2D( transmissionMap, vTransmissionMapUv ).r;
	#endif
	#ifdef USE_THICKNESSMAP
		material.thickness *= texture2D( thicknessMap, vThicknessMapUv ).g;
	#endif
	vec3 pos = vWorldPosition;
	vec3 v = normalize( cameraPosition - pos );
	vec3 n = inverseTransformDirection( normal, viewMatrix );
	vec4 transmitted = getIBLVolumeRefraction(
		n, v, material.roughness, material.diffuseColor, material.specularColor, material.specularF90,
		pos, modelMatrix, viewMatrix, projectionMatrix, material.dispersion, material.ior, material.thickness,
		material.attenuationColor, material.attenuationDistance );
	material.transmissionAlpha = mix( material.transmissionAlpha, transmitted.a, material.transmission );
	totalDiffuse = mix( totalDiffuse, transmitted.rgb, material.transmission );
#endif`,tA=`#ifdef USE_TRANSMISSION
	uniform float transmission;
	uniform float thickness;
	uniform float attenuationDistance;
	uniform vec3 attenuationColor;
	#ifdef USE_TRANSMISSIONMAP
		uniform sampler2D transmissionMap;
	#endif
	#ifdef USE_THICKNESSMAP
		uniform sampler2D thicknessMap;
	#endif
	uniform vec2 transmissionSamplerSize;
	uniform sampler2D transmissionSamplerMap;
	uniform mat4 modelMatrix;
	uniform mat4 projectionMatrix;
	varying vec3 vWorldPosition;
	float w0( float a ) {
		return ( 1.0 / 6.0 ) * ( a * ( a * ( - a + 3.0 ) - 3.0 ) + 1.0 );
	}
	float w1( float a ) {
		return ( 1.0 / 6.0 ) * ( a *  a * ( 3.0 * a - 6.0 ) + 4.0 );
	}
	float w2( float a ){
		return ( 1.0 / 6.0 ) * ( a * ( a * ( - 3.0 * a + 3.0 ) + 3.0 ) + 1.0 );
	}
	float w3( float a ) {
		return ( 1.0 / 6.0 ) * ( a * a * a );
	}
	float g0( float a ) {
		return w0( a ) + w1( a );
	}
	float g1( float a ) {
		return w2( a ) + w3( a );
	}
	float h0( float a ) {
		return - 1.0 + w1( a ) / ( w0( a ) + w1( a ) );
	}
	float h1( float a ) {
		return 1.0 + w3( a ) / ( w2( a ) + w3( a ) );
	}
	vec4 bicubic( sampler2D tex, vec2 uv, vec4 texelSize, float lod ) {
		uv = uv * texelSize.zw + 0.5;
		vec2 iuv = floor( uv );
		vec2 fuv = fract( uv );
		float g0x = g0( fuv.x );
		float g1x = g1( fuv.x );
		float h0x = h0( fuv.x );
		float h1x = h1( fuv.x );
		float h0y = h0( fuv.y );
		float h1y = h1( fuv.y );
		vec2 p0 = ( vec2( iuv.x + h0x, iuv.y + h0y ) - 0.5 ) * texelSize.xy;
		vec2 p1 = ( vec2( iuv.x + h1x, iuv.y + h0y ) - 0.5 ) * texelSize.xy;
		vec2 p2 = ( vec2( iuv.x + h0x, iuv.y + h1y ) - 0.5 ) * texelSize.xy;
		vec2 p3 = ( vec2( iuv.x + h1x, iuv.y + h1y ) - 0.5 ) * texelSize.xy;
		return g0( fuv.y ) * ( g0x * textureLod( tex, p0, lod ) + g1x * textureLod( tex, p1, lod ) ) +
			g1( fuv.y ) * ( g0x * textureLod( tex, p2, lod ) + g1x * textureLod( tex, p3, lod ) );
	}
	vec4 textureBicubic( sampler2D sampler, vec2 uv, float lod ) {
		vec2 fLodSize = vec2( textureSize( sampler, int( lod ) ) );
		vec2 cLodSize = vec2( textureSize( sampler, int( lod + 1.0 ) ) );
		vec2 fLodSizeInv = 1.0 / fLodSize;
		vec2 cLodSizeInv = 1.0 / cLodSize;
		vec4 fSample = bicubic( sampler, uv, vec4( fLodSizeInv, fLodSize ), floor( lod ) );
		vec4 cSample = bicubic( sampler, uv, vec4( cLodSizeInv, cLodSize ), ceil( lod ) );
		return mix( fSample, cSample, fract( lod ) );
	}
	vec3 getVolumeTransmissionRay( const in vec3 n, const in vec3 v, const in float thickness, const in float ior, const in mat4 modelMatrix ) {
		vec3 refractionVector = refract( - v, normalize( n ), 1.0 / ior );
		vec3 modelScale;
		modelScale.x = length( vec3( modelMatrix[ 0 ].xyz ) );
		modelScale.y = length( vec3( modelMatrix[ 1 ].xyz ) );
		modelScale.z = length( vec3( modelMatrix[ 2 ].xyz ) );
		return normalize( refractionVector ) * thickness * modelScale;
	}
	float applyIorToRoughness( const in float roughness, const in float ior ) {
		return roughness * clamp( ior * 2.0 - 2.0, 0.0, 1.0 );
	}
	vec4 getTransmissionSample( const in vec2 fragCoord, const in float roughness, const in float ior ) {
		float lod = log2( transmissionSamplerSize.x ) * applyIorToRoughness( roughness, ior );
		return textureBicubic( transmissionSamplerMap, fragCoord.xy, lod );
	}
	vec3 volumeAttenuation( const in float transmissionDistance, const in vec3 attenuationColor, const in float attenuationDistance ) {
		if ( isinf( attenuationDistance ) ) {
			return vec3( 1.0 );
		} else {
			vec3 attenuationCoefficient = -log( attenuationColor ) / attenuationDistance;
			vec3 transmittance = exp( - attenuationCoefficient * transmissionDistance );			return transmittance;
		}
	}
	vec4 getIBLVolumeRefraction( const in vec3 n, const in vec3 v, const in float roughness, const in vec3 diffuseColor,
		const in vec3 specularColor, const in float specularF90, const in vec3 position, const in mat4 modelMatrix,
		const in mat4 viewMatrix, const in mat4 projMatrix, const in float dispersion, const in float ior, const in float thickness,
		const in vec3 attenuationColor, const in float attenuationDistance ) {
		vec4 transmittedLight;
		vec3 transmittance;
		#ifdef USE_DISPERSION
			float halfSpread = ( ior - 1.0 ) * 0.025 * dispersion;
			vec3 iors = vec3( ior - halfSpread, ior, ior + halfSpread );
			for ( int i = 0; i < 3; i ++ ) {
				vec3 transmissionRay = getVolumeTransmissionRay( n, v, thickness, iors[ i ], modelMatrix );
				vec3 refractedRayExit = position + transmissionRay;
		
				vec4 ndcPos = projMatrix * viewMatrix * vec4( refractedRayExit, 1.0 );
				vec2 refractionCoords = ndcPos.xy / ndcPos.w;
				refractionCoords += 1.0;
				refractionCoords /= 2.0;
		
				vec4 transmissionSample = getTransmissionSample( refractionCoords, roughness, iors[ i ] );
				transmittedLight[ i ] = transmissionSample[ i ];
				transmittedLight.a += transmissionSample.a;
				transmittance[ i ] = diffuseColor[ i ] * volumeAttenuation( length( transmissionRay ), attenuationColor, attenuationDistance )[ i ];
			}
			transmittedLight.a /= 3.0;
		
		#else
		
			vec3 transmissionRay = getVolumeTransmissionRay( n, v, thickness, ior, modelMatrix );
			vec3 refractedRayExit = position + transmissionRay;
			vec4 ndcPos = projMatrix * viewMatrix * vec4( refractedRayExit, 1.0 );
			vec2 refractionCoords = ndcPos.xy / ndcPos.w;
			refractionCoords += 1.0;
			refractionCoords /= 2.0;
			transmittedLight = getTransmissionSample( refractionCoords, roughness, ior );
			transmittance = diffuseColor * volumeAttenuation( length( transmissionRay ), attenuationColor, attenuationDistance );
		
		#endif
		vec3 attenuatedColor = transmittance * transmittedLight.rgb;
		vec3 F = EnvironmentBRDF( n, v, specularColor, specularF90, roughness );
		float transmittanceFactor = ( transmittance.r + transmittance.g + transmittance.b ) / 3.0;
		return vec4( ( 1.0 - F ) * attenuatedColor, 1.0 - ( 1.0 - transmittedLight.a ) * transmittanceFactor );
	}
#endif`,nA=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	varying vec2 vUv;
#endif
#ifdef USE_MAP
	varying vec2 vMapUv;
#endif
#ifdef USE_ALPHAMAP
	varying vec2 vAlphaMapUv;
#endif
#ifdef USE_LIGHTMAP
	varying vec2 vLightMapUv;
#endif
#ifdef USE_AOMAP
	varying vec2 vAoMapUv;
#endif
#ifdef USE_BUMPMAP
	varying vec2 vBumpMapUv;
#endif
#ifdef USE_NORMALMAP
	varying vec2 vNormalMapUv;
#endif
#ifdef USE_EMISSIVEMAP
	varying vec2 vEmissiveMapUv;
#endif
#ifdef USE_METALNESSMAP
	varying vec2 vMetalnessMapUv;
#endif
#ifdef USE_ROUGHNESSMAP
	varying vec2 vRoughnessMapUv;
#endif
#ifdef USE_ANISOTROPYMAP
	varying vec2 vAnisotropyMapUv;
#endif
#ifdef USE_CLEARCOATMAP
	varying vec2 vClearcoatMapUv;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	varying vec2 vClearcoatNormalMapUv;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	varying vec2 vClearcoatRoughnessMapUv;
#endif
#ifdef USE_IRIDESCENCEMAP
	varying vec2 vIridescenceMapUv;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	varying vec2 vIridescenceThicknessMapUv;
#endif
#ifdef USE_SHEEN_COLORMAP
	varying vec2 vSheenColorMapUv;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	varying vec2 vSheenRoughnessMapUv;
#endif
#ifdef USE_SPECULARMAP
	varying vec2 vSpecularMapUv;
#endif
#ifdef USE_SPECULAR_COLORMAP
	varying vec2 vSpecularColorMapUv;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	varying vec2 vSpecularIntensityMapUv;
#endif
#ifdef USE_TRANSMISSIONMAP
	uniform mat3 transmissionMapTransform;
	varying vec2 vTransmissionMapUv;
#endif
#ifdef USE_THICKNESSMAP
	uniform mat3 thicknessMapTransform;
	varying vec2 vThicknessMapUv;
#endif`,iA=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	varying vec2 vUv;
#endif
#ifdef USE_MAP
	uniform mat3 mapTransform;
	varying vec2 vMapUv;
#endif
#ifdef USE_ALPHAMAP
	uniform mat3 alphaMapTransform;
	varying vec2 vAlphaMapUv;
#endif
#ifdef USE_LIGHTMAP
	uniform mat3 lightMapTransform;
	varying vec2 vLightMapUv;
#endif
#ifdef USE_AOMAP
	uniform mat3 aoMapTransform;
	varying vec2 vAoMapUv;
#endif
#ifdef USE_BUMPMAP
	uniform mat3 bumpMapTransform;
	varying vec2 vBumpMapUv;
#endif
#ifdef USE_NORMALMAP
	uniform mat3 normalMapTransform;
	varying vec2 vNormalMapUv;
#endif
#ifdef USE_DISPLACEMENTMAP
	uniform mat3 displacementMapTransform;
	varying vec2 vDisplacementMapUv;
#endif
#ifdef USE_EMISSIVEMAP
	uniform mat3 emissiveMapTransform;
	varying vec2 vEmissiveMapUv;
#endif
#ifdef USE_METALNESSMAP
	uniform mat3 metalnessMapTransform;
	varying vec2 vMetalnessMapUv;
#endif
#ifdef USE_ROUGHNESSMAP
	uniform mat3 roughnessMapTransform;
	varying vec2 vRoughnessMapUv;
#endif
#ifdef USE_ANISOTROPYMAP
	uniform mat3 anisotropyMapTransform;
	varying vec2 vAnisotropyMapUv;
#endif
#ifdef USE_CLEARCOATMAP
	uniform mat3 clearcoatMapTransform;
	varying vec2 vClearcoatMapUv;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	uniform mat3 clearcoatNormalMapTransform;
	varying vec2 vClearcoatNormalMapUv;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	uniform mat3 clearcoatRoughnessMapTransform;
	varying vec2 vClearcoatRoughnessMapUv;
#endif
#ifdef USE_SHEEN_COLORMAP
	uniform mat3 sheenColorMapTransform;
	varying vec2 vSheenColorMapUv;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	uniform mat3 sheenRoughnessMapTransform;
	varying vec2 vSheenRoughnessMapUv;
#endif
#ifdef USE_IRIDESCENCEMAP
	uniform mat3 iridescenceMapTransform;
	varying vec2 vIridescenceMapUv;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	uniform mat3 iridescenceThicknessMapTransform;
	varying vec2 vIridescenceThicknessMapUv;
#endif
#ifdef USE_SPECULARMAP
	uniform mat3 specularMapTransform;
	varying vec2 vSpecularMapUv;
#endif
#ifdef USE_SPECULAR_COLORMAP
	uniform mat3 specularColorMapTransform;
	varying vec2 vSpecularColorMapUv;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	uniform mat3 specularIntensityMapTransform;
	varying vec2 vSpecularIntensityMapUv;
#endif
#ifdef USE_TRANSMISSIONMAP
	uniform mat3 transmissionMapTransform;
	varying vec2 vTransmissionMapUv;
#endif
#ifdef USE_THICKNESSMAP
	uniform mat3 thicknessMapTransform;
	varying vec2 vThicknessMapUv;
#endif`,rA=`#if defined( USE_UV ) || defined( USE_ANISOTROPY )
	vUv = vec3( uv, 1 ).xy;
#endif
#ifdef USE_MAP
	vMapUv = ( mapTransform * vec3( MAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ALPHAMAP
	vAlphaMapUv = ( alphaMapTransform * vec3( ALPHAMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_LIGHTMAP
	vLightMapUv = ( lightMapTransform * vec3( LIGHTMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_AOMAP
	vAoMapUv = ( aoMapTransform * vec3( AOMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_BUMPMAP
	vBumpMapUv = ( bumpMapTransform * vec3( BUMPMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_NORMALMAP
	vNormalMapUv = ( normalMapTransform * vec3( NORMALMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_DISPLACEMENTMAP
	vDisplacementMapUv = ( displacementMapTransform * vec3( DISPLACEMENTMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_EMISSIVEMAP
	vEmissiveMapUv = ( emissiveMapTransform * vec3( EMISSIVEMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_METALNESSMAP
	vMetalnessMapUv = ( metalnessMapTransform * vec3( METALNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ROUGHNESSMAP
	vRoughnessMapUv = ( roughnessMapTransform * vec3( ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_ANISOTROPYMAP
	vAnisotropyMapUv = ( anisotropyMapTransform * vec3( ANISOTROPYMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOATMAP
	vClearcoatMapUv = ( clearcoatMapTransform * vec3( CLEARCOATMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOAT_NORMALMAP
	vClearcoatNormalMapUv = ( clearcoatNormalMapTransform * vec3( CLEARCOAT_NORMALMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_CLEARCOAT_ROUGHNESSMAP
	vClearcoatRoughnessMapUv = ( clearcoatRoughnessMapTransform * vec3( CLEARCOAT_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_IRIDESCENCEMAP
	vIridescenceMapUv = ( iridescenceMapTransform * vec3( IRIDESCENCEMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_IRIDESCENCE_THICKNESSMAP
	vIridescenceThicknessMapUv = ( iridescenceThicknessMapTransform * vec3( IRIDESCENCE_THICKNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SHEEN_COLORMAP
	vSheenColorMapUv = ( sheenColorMapTransform * vec3( SHEEN_COLORMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SHEEN_ROUGHNESSMAP
	vSheenRoughnessMapUv = ( sheenRoughnessMapTransform * vec3( SHEEN_ROUGHNESSMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULARMAP
	vSpecularMapUv = ( specularMapTransform * vec3( SPECULARMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULAR_COLORMAP
	vSpecularColorMapUv = ( specularColorMapTransform * vec3( SPECULAR_COLORMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_SPECULAR_INTENSITYMAP
	vSpecularIntensityMapUv = ( specularIntensityMapTransform * vec3( SPECULAR_INTENSITYMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_TRANSMISSIONMAP
	vTransmissionMapUv = ( transmissionMapTransform * vec3( TRANSMISSIONMAP_UV, 1 ) ).xy;
#endif
#ifdef USE_THICKNESSMAP
	vThicknessMapUv = ( thicknessMapTransform * vec3( THICKNESSMAP_UV, 1 ) ).xy;
#endif`,oA=`#if defined( USE_ENVMAP ) || defined( DISTANCE ) || defined ( USE_SHADOWMAP ) || defined ( USE_TRANSMISSION ) || NUM_SPOT_LIGHT_COORDS > 0
	vec4 worldPosition = vec4( transformed, 1.0 );
	#ifdef USE_BATCHING
		worldPosition = batchingMatrix * worldPosition;
	#endif
	#ifdef USE_INSTANCING
		worldPosition = instanceMatrix * worldPosition;
	#endif
	worldPosition = modelMatrix * worldPosition;
#endif`,sA=`varying vec2 vUv;
uniform mat3 uvTransform;
void main() {
	vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	gl_Position = vec4( position.xy, 1.0, 1.0 );
}`,aA=`uniform sampler2D t2D;
uniform float backgroundIntensity;
varying vec2 vUv;
void main() {
	vec4 texColor = texture2D( t2D, vUv );
	#ifdef DECODE_VIDEO_TEXTURE
		texColor = vec4( mix( pow( texColor.rgb * 0.9478672986 + vec3( 0.0521327014 ), vec3( 2.4 ) ), texColor.rgb * 0.0773993808, vec3( lessThanEqual( texColor.rgb, vec3( 0.04045 ) ) ) ), texColor.w );
	#endif
	texColor.rgb *= backgroundIntensity;
	gl_FragColor = texColor;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,cA=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,lA=`#ifdef ENVMAP_TYPE_CUBE
	uniform samplerCube envMap;
#elif defined( ENVMAP_TYPE_CUBE_UV )
	uniform sampler2D envMap;
#endif
uniform float flipEnvMap;
uniform float backgroundBlurriness;
uniform float backgroundIntensity;
uniform mat3 backgroundRotation;
varying vec3 vWorldDirection;
#include <cube_uv_reflection_fragment>
void main() {
	#ifdef ENVMAP_TYPE_CUBE
		vec4 texColor = textureCube( envMap, backgroundRotation * vec3( flipEnvMap * vWorldDirection.x, vWorldDirection.yz ) );
	#elif defined( ENVMAP_TYPE_CUBE_UV )
		vec4 texColor = textureCubeUV( envMap, backgroundRotation * vWorldDirection, backgroundBlurriness );
	#else
		vec4 texColor = vec4( 0.0, 0.0, 0.0, 1.0 );
	#endif
	texColor.rgb *= backgroundIntensity;
	gl_FragColor = texColor;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,uA=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
	gl_Position.z = gl_Position.w;
}`,dA=`uniform samplerCube tCube;
uniform float tFlip;
uniform float opacity;
varying vec3 vWorldDirection;
void main() {
	vec4 texColor = textureCube( tCube, vec3( tFlip * vWorldDirection.x, vWorldDirection.yz ) );
	gl_FragColor = texColor;
	gl_FragColor.a *= opacity;
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,fA=`#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
varying vec2 vHighPrecisionZW;
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <skinbase_vertex>
	#include <morphinstance_vertex>
	#ifdef USE_DISPLACEMENTMAP
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vHighPrecisionZW = gl_Position.zw;
}`,hA=`#if DEPTH_PACKING == 3200
	uniform float opacity;
#endif
#include <common>
#include <packing>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
varying vec2 vHighPrecisionZW;
void main() {
	vec4 diffuseColor = vec4( 1.0 );
	#include <clipping_planes_fragment>
	#if DEPTH_PACKING == 3200
		diffuseColor.a = opacity;
	#endif
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <logdepthbuf_fragment>
	float fragCoordZ = 0.5 * vHighPrecisionZW[0] / vHighPrecisionZW[1] + 0.5;
	#if DEPTH_PACKING == 3200
		gl_FragColor = vec4( vec3( 1.0 - fragCoordZ ), opacity );
	#elif DEPTH_PACKING == 3201
		gl_FragColor = packDepthToRGBA( fragCoordZ );
	#elif DEPTH_PACKING == 3202
		gl_FragColor = vec4( packDepthToRGB( fragCoordZ ), 1.0 );
	#elif DEPTH_PACKING == 3203
		gl_FragColor = vec4( packDepthToRG( fragCoordZ ), 0.0, 1.0 );
	#endif
}`,pA=`#define DISTANCE
varying vec3 vWorldPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <skinbase_vertex>
	#include <morphinstance_vertex>
	#ifdef USE_DISPLACEMENTMAP
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <worldpos_vertex>
	#include <clipping_planes_vertex>
	vWorldPosition = worldPosition.xyz;
}`,mA=`#define DISTANCE
uniform vec3 referencePosition;
uniform float nearDistance;
uniform float farDistance;
varying vec3 vWorldPosition;
#include <common>
#include <packing>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <clipping_planes_pars_fragment>
void main () {
	vec4 diffuseColor = vec4( 1.0 );
	#include <clipping_planes_fragment>
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	float dist = length( vWorldPosition - referencePosition );
	dist = ( dist - nearDistance ) / ( farDistance - nearDistance );
	dist = saturate( dist );
	gl_FragColor = packDepthToRGBA( dist );
}`,gA=`varying vec3 vWorldDirection;
#include <common>
void main() {
	vWorldDirection = transformDirection( position, modelMatrix );
	#include <begin_vertex>
	#include <project_vertex>
}`,vA=`uniform sampler2D tEquirect;
varying vec3 vWorldDirection;
#include <common>
void main() {
	vec3 direction = normalize( vWorldDirection );
	vec2 sampleUV = equirectUv( direction );
	gl_FragColor = texture2D( tEquirect, sampleUV );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
}`,yA=`uniform float scale;
attribute float lineDistance;
varying float vLineDistance;
#include <common>
#include <uv_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	vLineDistance = scale * lineDistance;
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
}`,_A=`uniform vec3 diffuse;
uniform float opacity;
uniform float dashSize;
uniform float totalSize;
varying float vLineDistance;
#include <common>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	if ( mod( vLineDistance, totalSize ) > dashSize ) {
		discard;
	}
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,xA=`#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#if defined ( USE_ENVMAP ) || defined ( USE_SKINNING )
		#include <beginnormal_vertex>
		#include <morphnormal_vertex>
		#include <skinbase_vertex>
		#include <skinnormal_vertex>
		#include <defaultnormal_vertex>
	#endif
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <fog_vertex>
}`,EA=`uniform vec3 diffuse;
uniform float opacity;
#ifndef FLAT_SHADED
	varying vec3 vNormal;
#endif
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <fog_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	#ifdef USE_LIGHTMAP
		vec4 lightMapTexel = texture2D( lightMap, vLightMapUv );
		reflectedLight.indirectDiffuse += lightMapTexel.rgb * lightMapIntensity * RECIPROCAL_PI;
	#else
		reflectedLight.indirectDiffuse += vec3( 1.0 );
	#endif
	#include <aomap_fragment>
	reflectedLight.indirectDiffuse *= diffuseColor.rgb;
	vec3 outgoingLight = reflectedLight.indirectDiffuse;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,SA=`#define LAMBERT
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,bA=`#define LAMBERT
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float opacity;
#include <common>
#include <packing>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_lambert_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_lambert_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + totalEmissiveRadiance;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,MA=`#define MATCAP
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <color_pars_vertex>
#include <displacementmap_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
	vViewPosition = - mvPosition.xyz;
}`,wA=`#define MATCAP
uniform vec3 diffuse;
uniform float opacity;
uniform sampler2D matcap;
varying vec3 vViewPosition;
#include <common>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <normal_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	vec3 viewDir = normalize( vViewPosition );
	vec3 x = normalize( vec3( viewDir.z, 0.0, - viewDir.x ) );
	vec3 y = cross( viewDir, x );
	vec2 uv = vec2( dot( x, normal ), dot( y, normal ) ) * 0.495 + 0.5;
	#ifdef USE_MATCAP
		vec4 matcapColor = texture2D( matcap, uv );
	#else
		vec4 matcapColor = vec4( vec3( mix( 0.2, 0.8, uv.y ) ), 1.0 );
	#endif
	vec3 outgoingLight = diffuseColor.rgb * matcapColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,TA=`#define NORMAL
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	varying vec3 vViewPosition;
#endif
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	vViewPosition = - mvPosition.xyz;
#endif
}`,CA=`#define NORMAL
uniform float opacity;
#if defined( FLAT_SHADED ) || defined( USE_BUMPMAP ) || defined( USE_NORMALMAP_TANGENTSPACE )
	varying vec3 vViewPosition;
#endif
#include <packing>
#include <uv_pars_fragment>
#include <normal_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( 0.0, 0.0, 0.0, opacity );
	#include <clipping_planes_fragment>
	#include <logdepthbuf_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	gl_FragColor = vec4( packNormalToRGB( normal ), diffuseColor.a );
	#ifdef OPAQUE
		gl_FragColor.a = 1.0;
	#endif
}`,IA=`#define PHONG
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <envmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <envmap_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,AA=`#define PHONG
uniform vec3 diffuse;
uniform vec3 emissive;
uniform vec3 specular;
uniform float shininess;
uniform float opacity;
#include <common>
#include <packing>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_phong_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <specularmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <specularmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_phong_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + reflectedLight.directSpecular + reflectedLight.indirectSpecular + totalEmissiveRadiance;
	#include <envmap_fragment>
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,DA=`#define STANDARD
varying vec3 vViewPosition;
#ifdef USE_TRANSMISSION
	varying vec3 vWorldPosition;
#endif
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
#ifdef USE_TRANSMISSION
	vWorldPosition = worldPosition.xyz;
#endif
}`,RA=`#define STANDARD
#ifdef PHYSICAL
	#define IOR
	#define USE_SPECULAR
#endif
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float roughness;
uniform float metalness;
uniform float opacity;
#ifdef IOR
	uniform float ior;
#endif
#ifdef USE_SPECULAR
	uniform float specularIntensity;
	uniform vec3 specularColor;
	#ifdef USE_SPECULAR_COLORMAP
		uniform sampler2D specularColorMap;
	#endif
	#ifdef USE_SPECULAR_INTENSITYMAP
		uniform sampler2D specularIntensityMap;
	#endif
#endif
#ifdef USE_CLEARCOAT
	uniform float clearcoat;
	uniform float clearcoatRoughness;
#endif
#ifdef USE_DISPERSION
	uniform float dispersion;
#endif
#ifdef USE_IRIDESCENCE
	uniform float iridescence;
	uniform float iridescenceIOR;
	uniform float iridescenceThicknessMinimum;
	uniform float iridescenceThicknessMaximum;
#endif
#ifdef USE_SHEEN
	uniform vec3 sheenColor;
	uniform float sheenRoughness;
	#ifdef USE_SHEEN_COLORMAP
		uniform sampler2D sheenColorMap;
	#endif
	#ifdef USE_SHEEN_ROUGHNESSMAP
		uniform sampler2D sheenRoughnessMap;
	#endif
#endif
#ifdef USE_ANISOTROPY
	uniform vec2 anisotropyVector;
	#ifdef USE_ANISOTROPYMAP
		uniform sampler2D anisotropyMap;
	#endif
#endif
varying vec3 vViewPosition;
#include <common>
#include <packing>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <iridescence_fragment>
#include <cube_uv_reflection_fragment>
#include <envmap_common_pars_fragment>
#include <envmap_physical_pars_fragment>
#include <fog_pars_fragment>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_physical_pars_fragment>
#include <transmission_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <clearcoat_pars_fragment>
#include <iridescence_pars_fragment>
#include <roughnessmap_pars_fragment>
#include <metalnessmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <roughnessmap_fragment>
	#include <metalnessmap_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <clearcoat_normal_fragment_begin>
	#include <clearcoat_normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_physical_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 totalDiffuse = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse;
	vec3 totalSpecular = reflectedLight.directSpecular + reflectedLight.indirectSpecular;
	#include <transmission_fragment>
	vec3 outgoingLight = totalDiffuse + totalSpecular + totalEmissiveRadiance;
	#ifdef USE_SHEEN
		float sheenEnergyComp = 1.0 - 0.157 * max3( material.sheenColor );
		outgoingLight = outgoingLight * sheenEnergyComp + sheenSpecularDirect + sheenSpecularIndirect;
	#endif
	#ifdef USE_CLEARCOAT
		float dotNVcc = saturate( dot( geometryClearcoatNormal, geometryViewDir ) );
		vec3 Fcc = F_Schlick( material.clearcoatF0, material.clearcoatF90, dotNVcc );
		outgoingLight = outgoingLight * ( 1.0 - material.clearcoat * Fcc ) + ( clearcoatSpecularDirect + clearcoatSpecularIndirect ) * material.clearcoat;
	#endif
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,NA=`#define TOON
varying vec3 vViewPosition;
#include <common>
#include <batching_pars_vertex>
#include <uv_pars_vertex>
#include <displacementmap_pars_vertex>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <normal_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <shadowmap_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <normal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <displacementmap_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	vViewPosition = - mvPosition.xyz;
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,PA=`#define TOON
uniform vec3 diffuse;
uniform vec3 emissive;
uniform float opacity;
#include <common>
#include <packing>
#include <dithering_pars_fragment>
#include <color_pars_fragment>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <aomap_pars_fragment>
#include <lightmap_pars_fragment>
#include <emissivemap_pars_fragment>
#include <gradientmap_pars_fragment>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <normal_pars_fragment>
#include <lights_toon_pars_fragment>
#include <shadowmap_pars_fragment>
#include <bumpmap_pars_fragment>
#include <normalmap_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	ReflectedLight reflectedLight = ReflectedLight( vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ), vec3( 0.0 ) );
	vec3 totalEmissiveRadiance = emissive;
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <color_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	#include <normal_fragment_begin>
	#include <normal_fragment_maps>
	#include <emissivemap_fragment>
	#include <lights_toon_fragment>
	#include <lights_fragment_begin>
	#include <lights_fragment_maps>
	#include <lights_fragment_end>
	#include <aomap_fragment>
	vec3 outgoingLight = reflectedLight.directDiffuse + reflectedLight.indirectDiffuse + totalEmissiveRadiance;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
	#include <dithering_fragment>
}`,LA=`uniform float size;
uniform float scale;
#include <common>
#include <color_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
#ifdef USE_POINTS_UV
	varying vec2 vUv;
	uniform mat3 uvTransform;
#endif
void main() {
	#ifdef USE_POINTS_UV
		vUv = ( uvTransform * vec3( uv, 1 ) ).xy;
	#endif
	#include <color_vertex>
	#include <morphinstance_vertex>
	#include <morphcolor_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <project_vertex>
	gl_PointSize = size;
	#ifdef USE_SIZEATTENUATION
		bool isPerspective = isPerspectiveMatrix( projectionMatrix );
		if ( isPerspective ) gl_PointSize *= ( scale / - mvPosition.z );
	#endif
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <worldpos_vertex>
	#include <fog_vertex>
}`,OA=`uniform vec3 diffuse;
uniform float opacity;
#include <common>
#include <color_pars_fragment>
#include <map_particle_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_particle_fragment>
	#include <color_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
	#include <premultiplied_alpha_fragment>
}`,kA=`#include <common>
#include <batching_pars_vertex>
#include <fog_pars_vertex>
#include <morphtarget_pars_vertex>
#include <skinning_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <shadowmap_pars_vertex>
void main() {
	#include <batching_vertex>
	#include <beginnormal_vertex>
	#include <morphinstance_vertex>
	#include <morphnormal_vertex>
	#include <skinbase_vertex>
	#include <skinnormal_vertex>
	#include <defaultnormal_vertex>
	#include <begin_vertex>
	#include <morphtarget_vertex>
	#include <skinning_vertex>
	#include <project_vertex>
	#include <logdepthbuf_vertex>
	#include <worldpos_vertex>
	#include <shadowmap_vertex>
	#include <fog_vertex>
}`,FA=`uniform vec3 color;
uniform float opacity;
#include <common>
#include <packing>
#include <fog_pars_fragment>
#include <bsdfs>
#include <lights_pars_begin>
#include <logdepthbuf_pars_fragment>
#include <shadowmap_pars_fragment>
#include <shadowmask_pars_fragment>
void main() {
	#include <logdepthbuf_fragment>
	gl_FragColor = vec4( color, opacity * ( 1.0 - getShadowMask() ) );
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
}`,UA=`uniform float rotation;
uniform vec2 center;
#include <common>
#include <uv_pars_vertex>
#include <fog_pars_vertex>
#include <logdepthbuf_pars_vertex>
#include <clipping_planes_pars_vertex>
void main() {
	#include <uv_vertex>
	vec4 mvPosition = modelViewMatrix[ 3 ];
	vec2 scale = vec2( length( modelMatrix[ 0 ].xyz ), length( modelMatrix[ 1 ].xyz ) );
	#ifndef USE_SIZEATTENUATION
		bool isPerspective = isPerspectiveMatrix( projectionMatrix );
		if ( isPerspective ) scale *= - mvPosition.z;
	#endif
	vec2 alignedPosition = ( position.xy - ( center - vec2( 0.5 ) ) ) * scale;
	vec2 rotatedPosition;
	rotatedPosition.x = cos( rotation ) * alignedPosition.x - sin( rotation ) * alignedPosition.y;
	rotatedPosition.y = sin( rotation ) * alignedPosition.x + cos( rotation ) * alignedPosition.y;
	mvPosition.xy += rotatedPosition;
	gl_Position = projectionMatrix * mvPosition;
	#include <logdepthbuf_vertex>
	#include <clipping_planes_vertex>
	#include <fog_vertex>
}`,BA=`uniform vec3 diffuse;
uniform float opacity;
#include <common>
#include <uv_pars_fragment>
#include <map_pars_fragment>
#include <alphamap_pars_fragment>
#include <alphatest_pars_fragment>
#include <alphahash_pars_fragment>
#include <fog_pars_fragment>
#include <logdepthbuf_pars_fragment>
#include <clipping_planes_pars_fragment>
void main() {
	vec4 diffuseColor = vec4( diffuse, opacity );
	#include <clipping_planes_fragment>
	vec3 outgoingLight = vec3( 0.0 );
	#include <logdepthbuf_fragment>
	#include <map_fragment>
	#include <alphamap_fragment>
	#include <alphatest_fragment>
	#include <alphahash_fragment>
	outgoingLight = diffuseColor.rgb;
	#include <opaque_fragment>
	#include <tonemapping_fragment>
	#include <colorspace_fragment>
	#include <fog_fragment>
}`,ze={alphahash_fragment:aC,alphahash_pars_fragment:cC,alphamap_fragment:lC,alphamap_pars_fragment:uC,alphatest_fragment:dC,alphatest_pars_fragment:fC,aomap_fragment:hC,aomap_pars_fragment:pC,batching_pars_vertex:mC,batching_vertex:gC,begin_vertex:vC,beginnormal_vertex:yC,bsdfs:_C,iridescence_fragment:xC,bumpmap_pars_fragment:EC,clipping_planes_fragment:SC,clipping_planes_pars_fragment:bC,clipping_planes_pars_vertex:MC,clipping_planes_vertex:wC,color_fragment:TC,color_pars_fragment:CC,color_pars_vertex:IC,color_vertex:AC,common:DC,cube_uv_reflection_fragment:RC,defaultnormal_vertex:NC,displacementmap_pars_vertex:PC,displacementmap_vertex:LC,emissivemap_fragment:OC,emissivemap_pars_fragment:kC,colorspace_fragment:FC,colorspace_pars_fragment:UC,envmap_fragment:BC,envmap_common_pars_fragment:HC,envmap_pars_fragment:VC,envmap_pars_vertex:zC,envmap_physical_pars_fragment:QC,envmap_vertex:GC,fog_vertex:jC,fog_pars_vertex:WC,fog_fragment:$C,fog_pars_fragment:qC,gradientmap_pars_fragment:XC,lightmap_pars_fragment:YC,lights_lambert_fragment:ZC,lights_lambert_pars_fragment:KC,lights_pars_begin:JC,lights_toon_fragment:eI,lights_toon_pars_fragment:tI,lights_phong_fragment:nI,lights_phong_pars_fragment:iI,lights_physical_fragment:rI,lights_physical_pars_fragment:oI,lights_fragment_begin:sI,lights_fragment_maps:aI,lights_fragment_end:cI,logdepthbuf_fragment:lI,logdepthbuf_pars_fragment:uI,logdepthbuf_pars_vertex:dI,logdepthbuf_vertex:fI,map_fragment:hI,map_pars_fragment:pI,map_particle_fragment:mI,map_particle_pars_fragment:gI,metalnessmap_fragment:vI,metalnessmap_pars_fragment:yI,morphinstance_vertex:_I,morphcolor_vertex:xI,morphnormal_vertex:EI,morphtarget_pars_vertex:SI,morphtarget_vertex:bI,normal_fragment_begin:MI,normal_fragment_maps:wI,normal_pars_fragment:TI,normal_pars_vertex:CI,normal_vertex:II,normalmap_pars_fragment:AI,clearcoat_normal_fragment_begin:DI,clearcoat_normal_fragment_maps:RI,clearcoat_pars_fragment:NI,iridescence_pars_fragment:PI,opaque_fragment:LI,packing:OI,premultiplied_alpha_fragment:kI,project_vertex:FI,dithering_fragment:UI,dithering_pars_fragment:BI,roughnessmap_fragment:HI,roughnessmap_pars_fragment:VI,shadowmap_pars_fragment:zI,shadowmap_pars_vertex:GI,shadowmap_vertex:jI,shadowmask_pars_fragment:WI,skinbase_vertex:$I,skinning_pars_vertex:qI,skinning_vertex:XI,skinnormal_vertex:YI,specularmap_fragment:ZI,specularmap_pars_fragment:KI,tonemapping_fragment:JI,tonemapping_pars_fragment:QI,transmission_fragment:eA,transmission_pars_fragment:tA,uv_pars_fragment:nA,uv_pars_vertex:iA,uv_vertex:rA,worldpos_vertex:oA,background_vert:sA,background_frag:aA,backgroundCube_vert:cA,backgroundCube_frag:lA,cube_vert:uA,cube_frag:dA,depth_vert:fA,depth_frag:hA,distanceRGBA_vert:pA,distanceRGBA_frag:mA,equirect_vert:gA,equirect_frag:vA,linedashed_vert:yA,linedashed_frag:_A,meshbasic_vert:xA,meshbasic_frag:EA,meshlambert_vert:SA,meshlambert_frag:bA,meshmatcap_vert:MA,meshmatcap_frag:wA,meshnormal_vert:TA,meshnormal_frag:CA,meshphong_vert:IA,meshphong_frag:AA,meshphysical_vert:DA,meshphysical_frag:RA,meshtoon_vert:NA,meshtoon_frag:PA,points_vert:LA,points_frag:OA,shadow_vert:kA,shadow_frag:FA,sprite_vert:UA,sprite_frag:BA},ae={common:{diffuse:{value:new Qe(16777215)},opacity:{value:1},map:{value:null},mapTransform:{value:new Ge},alphaMap:{value:null},alphaMapTransform:{value:new Ge},alphaTest:{value:0}},specularmap:{specularMap:{value:null},specularMapTransform:{value:new Ge}},envmap:{envMap:{value:null},envMapRotation:{value:new Ge},flipEnvMap:{value:-1},reflectivity:{value:1},ior:{value:1.5},refractionRatio:{value:.98}},aomap:{aoMap:{value:null},aoMapIntensity:{value:1},aoMapTransform:{value:new Ge}},lightmap:{lightMap:{value:null},lightMapIntensity:{value:1},lightMapTransform:{value:new Ge}},bumpmap:{bumpMap:{value:null},bumpMapTransform:{value:new Ge},bumpScale:{value:1}},normalmap:{normalMap:{value:null},normalMapTransform:{value:new Ge},normalScale:{value:new nt(1,1)}},displacementmap:{displacementMap:{value:null},displacementMapTransform:{value:new Ge},displacementScale:{value:1},displacementBias:{value:0}},emissivemap:{emissiveMap:{value:null},emissiveMapTransform:{value:new Ge}},metalnessmap:{metalnessMap:{value:null},metalnessMapTransform:{value:new Ge}},roughnessmap:{roughnessMap:{value:null},roughnessMapTransform:{value:new Ge}},gradientmap:{gradientMap:{value:null}},fog:{fogDensity:{value:25e-5},fogNear:{value:1},fogFar:{value:2e3},fogColor:{value:new Qe(16777215)}},lights:{ambientLightColor:{value:[]},lightProbe:{value:[]},directionalLights:{value:[],properties:{direction:{},color:{}}},directionalLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},directionalShadowMap:{value:[]},directionalShadowMatrix:{value:[]},spotLights:{value:[],properties:{color:{},position:{},direction:{},distance:{},coneCos:{},penumbraCos:{},decay:{}}},spotLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{}}},spotLightMap:{value:[]},spotShadowMap:{value:[]},spotLightMatrix:{value:[]},pointLights:{value:[],properties:{color:{},position:{},decay:{},distance:{}}},pointLightShadows:{value:[],properties:{shadowIntensity:1,shadowBias:{},shadowNormalBias:{},shadowRadius:{},shadowMapSize:{},shadowCameraNear:{},shadowCameraFar:{}}},pointShadowMap:{value:[]},pointShadowMatrix:{value:[]},hemisphereLights:{value:[],properties:{direction:{},skyColor:{},groundColor:{}}},rectAreaLights:{value:[],properties:{color:{},position:{},width:{},height:{}}},ltc_1:{value:null},ltc_2:{value:null}},points:{diffuse:{value:new Qe(16777215)},opacity:{value:1},size:{value:1},scale:{value:1},map:{value:null},alphaMap:{value:null},alphaMapTransform:{value:new Ge},alphaTest:{value:0},uvTransform:{value:new Ge}},sprite:{diffuse:{value:new Qe(16777215)},opacity:{value:1},center:{value:new nt(.5,.5)},rotation:{value:0},map:{value:null},mapTransform:{value:new Ge},alphaMap:{value:null},alphaMapTransform:{value:new Ge},alphaTest:{value:0}}},ci={basic:{uniforms:tn([ae.common,ae.specularmap,ae.envmap,ae.aomap,ae.lightmap,ae.fog]),vertexShader:ze.meshbasic_vert,fragmentShader:ze.meshbasic_frag},lambert:{uniforms:tn([ae.common,ae.specularmap,ae.envmap,ae.aomap,ae.lightmap,ae.emissivemap,ae.bumpmap,ae.normalmap,ae.displacementmap,ae.fog,ae.lights,{emissive:{value:new Qe(0)}}]),vertexShader:ze.meshlambert_vert,fragmentShader:ze.meshlambert_frag},phong:{uniforms:tn([ae.common,ae.specularmap,ae.envmap,ae.aomap,ae.lightmap,ae.emissivemap,ae.bumpmap,ae.normalmap,ae.displacementmap,ae.fog,ae.lights,{emissive:{value:new Qe(0)},specular:{value:new Qe(1118481)},shininess:{value:30}}]),vertexShader:ze.meshphong_vert,fragmentShader:ze.meshphong_frag},standard:{uniforms:tn([ae.common,ae.envmap,ae.aomap,ae.lightmap,ae.emissivemap,ae.bumpmap,ae.normalmap,ae.displacementmap,ae.roughnessmap,ae.metalnessmap,ae.fog,ae.lights,{emissive:{value:new Qe(0)},roughness:{value:1},metalness:{value:0},envMapIntensity:{value:1}}]),vertexShader:ze.meshphysical_vert,fragmentShader:ze.meshphysical_frag},toon:{uniforms:tn([ae.common,ae.aomap,ae.lightmap,ae.emissivemap,ae.bumpmap,ae.normalmap,ae.displacementmap,ae.gradientmap,ae.fog,ae.lights,{emissive:{value:new Qe(0)}}]),vertexShader:ze.meshtoon_vert,fragmentShader:ze.meshtoon_frag},matcap:{uniforms:tn([ae.common,ae.bumpmap,ae.normalmap,ae.displacementmap,ae.fog,{matcap:{value:null}}]),vertexShader:ze.meshmatcap_vert,fragmentShader:ze.meshmatcap_frag},points:{uniforms:tn([ae.points,ae.fog]),vertexShader:ze.points_vert,fragmentShader:ze.points_frag},dashed:{uniforms:tn([ae.common,ae.fog,{scale:{value:1},dashSize:{value:1},totalSize:{value:2}}]),vertexShader:ze.linedashed_vert,fragmentShader:ze.linedashed_frag},depth:{uniforms:tn([ae.common,ae.displacementmap]),vertexShader:ze.depth_vert,fragmentShader:ze.depth_frag},normal:{uniforms:tn([ae.common,ae.bumpmap,ae.normalmap,ae.displacementmap,{opacity:{value:1}}]),vertexShader:ze.meshnormal_vert,fragmentShader:ze.meshnormal_frag},sprite:{uniforms:tn([ae.sprite,ae.fog]),vertexShader:ze.sprite_vert,fragmentShader:ze.sprite_frag},background:{uniforms:{uvTransform:{value:new Ge},t2D:{value:null},backgroundIntensity:{value:1}},vertexShader:ze.background_vert,fragmentShader:ze.background_frag},backgroundCube:{uniforms:{envMap:{value:null},flipEnvMap:{value:-1},backgroundBlurriness:{value:0},backgroundIntensity:{value:1},backgroundRotation:{value:new Ge}},vertexShader:ze.backgroundCube_vert,fragmentShader:ze.backgroundCube_frag},cube:{uniforms:{tCube:{value:null},tFlip:{value:-1},opacity:{value:1}},vertexShader:ze.cube_vert,fragmentShader:ze.cube_frag},equirect:{uniforms:{tEquirect:{value:null}},vertexShader:ze.equirect_vert,fragmentShader:ze.equirect_frag},distanceRGBA:{uniforms:tn([ae.common,ae.displacementmap,{referencePosition:{value:new k},nearDistance:{value:1},farDistance:{value:1e3}}]),vertexShader:ze.distanceRGBA_vert,fragmentShader:ze.distanceRGBA_frag},shadow:{uniforms:tn([ae.lights,ae.fog,{color:{value:new Qe(0)},opacity:{value:1}}]),vertexShader:ze.shadow_vert,fragmentShader:ze.shadow_frag}};ci.physical={uniforms:tn([ci.standard.uniforms,{clearcoat:{value:0},clearcoatMap:{value:null},clearcoatMapTransform:{value:new Ge},clearcoatNormalMap:{value:null},clearcoatNormalMapTransform:{value:new Ge},clearcoatNormalScale:{value:new nt(1,1)},clearcoatRoughness:{value:0},clearcoatRoughnessMap:{value:null},clearcoatRoughnessMapTransform:{value:new Ge},dispersion:{value:0},iridescence:{value:0},iridescenceMap:{value:null},iridescenceMapTransform:{value:new Ge},iridescenceIOR:{value:1.3},iridescenceThicknessMinimum:{value:100},iridescenceThicknessMaximum:{value:400},iridescenceThicknessMap:{value:null},iridescenceThicknessMapTransform:{value:new Ge},sheen:{value:0},sheenColor:{value:new Qe(0)},sheenColorMap:{value:null},sheenColorMapTransform:{value:new Ge},sheenRoughness:{value:1},sheenRoughnessMap:{value:null},sheenRoughnessMapTransform:{value:new Ge},transmission:{value:0},transmissionMap:{value:null},transmissionMapTransform:{value:new Ge},transmissionSamplerSize:{value:new nt},transmissionSamplerMap:{value:null},thickness:{value:0},thicknessMap:{value:null},thicknessMapTransform:{value:new Ge},attenuationDistance:{value:0},attenuationColor:{value:new Qe(0)},specularColor:{value:new Qe(1,1,1)},specularColorMap:{value:null},specularColorMapTransform:{value:new Ge},specularIntensity:{value:1},specularIntensityMap:{value:null},specularIntensityMapTransform:{value:new Ge},anisotropyVector:{value:new nt},anisotropyMap:{value:null},anisotropyMapTransform:{value:new Ge}}]),vertexShader:ze.meshphysical_vert,fragmentShader:ze.meshphysical_frag};var vl={r:0,b:0,g:0},Fr=new li,HA=new Dt;function VA(n,e,t,i,r,o,s){let a=new Qe(0),c=o===!0?0:1,l,u,f=null,h=0,p=null;function v(C){let M=C.isScene===!0?C.background:null;return M&&M.isTexture&&(M=(C.backgroundBlurriness>0?t:e).get(M)),M}function E(C){let M=!1,I=v(C);I===null?g(a,c):I&&I.isColor&&(g(I,1),M=!0);let B=n.xr.getEnvironmentBlendMode();B==="additive"?i.buffers.color.setClear(0,0,0,1,s):B==="alpha-blend"&&i.buffers.color.setClear(0,0,0,0,s),(n.autoClear||M)&&(i.buffers.depth.setTest(!0),i.buffers.depth.setMask(!0),i.buffers.color.setMask(!0),n.clear(n.autoClearColor,n.autoClearDepth,n.autoClearStencil))}function m(C,M){let I=v(M);I&&(I.isCubeTexture||I.mapping===Jl)?(u===void 0&&(u=new dn(new Xr(1,1,1),new ui({name:"BackgroundCubeMaterial",uniforms:rs(ci.backgroundCube.uniforms),vertexShader:ci.backgroundCube.vertexShader,fragmentShader:ci.backgroundCube.fragmentShader,side:fn,depthTest:!1,depthWrite:!1,fog:!1})),u.geometry.deleteAttribute("normal"),u.geometry.deleteAttribute("uv"),u.onBeforeRender=function(B,N,A){this.matrixWorld.copyPosition(A.matrixWorld)},Object.defineProperty(u.material,"envMap",{get:function(){return this.uniforms.envMap.value}}),r.update(u)),Fr.copy(M.backgroundRotation),Fr.x*=-1,Fr.y*=-1,Fr.z*=-1,I.isCubeTexture&&I.isRenderTargetTexture===!1&&(Fr.y*=-1,Fr.z*=-1),u.material.uniforms.envMap.value=I,u.material.uniforms.flipEnvMap.value=I.isCubeTexture&&I.isRenderTargetTexture===!1?-1:1,u.material.uniforms.backgroundBlurriness.value=M.backgroundBlurriness,u.material.uniforms.backgroundIntensity.value=M.backgroundIntensity,u.material.uniforms.backgroundRotation.value.setFromMatrix4(HA.makeRotationFromEuler(Fr)),u.material.toneMapped=lt.getTransfer(I.colorSpace)!==St,(f!==I||h!==I.version||p!==n.toneMapping)&&(u.material.needsUpdate=!0,f=I,h=I.version,p=n.toneMapping),u.layers.enableAll(),C.unshift(u,u.geometry,u.material,0,0,null)):I&&I.isTexture&&(l===void 0&&(l=new dn(new Hl(2,2),new ui({name:"BackgroundMaterial",uniforms:rs(ci.background.uniforms),vertexShader:ci.background.vertexShader,fragmentShader:ci.background.fragmentShader,side:rr,depthTest:!1,depthWrite:!1,fog:!1})),l.geometry.deleteAttribute("normal"),Object.defineProperty(l.material,"map",{get:function(){return this.uniforms.t2D.value}}),r.update(l)),l.material.uniforms.t2D.value=I,l.material.uniforms.backgroundIntensity.value=M.backgroundIntensity,l.material.toneMapped=lt.getTransfer(I.colorSpace)!==St,I.matrixAutoUpdate===!0&&I.updateMatrix(),l.material.uniforms.uvTransform.value.copy(I.matrix),(f!==I||h!==I.version||p!==n.toneMapping)&&(l.material.needsUpdate=!0,f=I,h=I.version,p=n.toneMapping),l.layers.enableAll(),C.unshift(l,l.geometry,l.material,0,0,null))}function g(C,M){C.getRGB(vl,nx(n)),i.buffers.color.setClear(vl.r,vl.g,vl.b,M,s)}return{getClearColor:function(){return a},setClearColor:function(C,M=1){a.set(C),c=M,g(a,c)},getClearAlpha:function(){return c},setClearAlpha:function(C){c=C,g(a,c)},render:E,addToRenderList:m}}function zA(n,e){let t=n.getParameter(n.MAX_VERTEX_ATTRIBS),i={},r=h(null),o=r,s=!1;function a(y,S,W,z,$){let ee=!1,V=f(z,W,S);o!==V&&(o=V,l(o.object)),ee=p(y,z,W,$),ee&&v(y,z,W,$),$!==null&&e.update($,n.ELEMENT_ARRAY_BUFFER),(ee||s)&&(s=!1,I(y,S,W,z),$!==null&&n.bindBuffer(n.ELEMENT_ARRAY_BUFFER,e.get($).buffer))}function c(){return n.createVertexArray()}function l(y){return n.bindVertexArray(y)}function u(y){return n.deleteVertexArray(y)}function f(y,S,W){let z=W.wireframe===!0,$=i[y.id];$===void 0&&($={},i[y.id]=$);let ee=$[S.id];ee===void 0&&(ee={},$[S.id]=ee);let V=ee[z];return V===void 0&&(V=h(c()),ee[z]=V),V}function h(y){let S=[],W=[],z=[];for(let $=0;$<t;$++)S[$]=0,W[$]=0,z[$]=0;return{geometry:null,program:null,wireframe:!1,newAttributes:S,enabledAttributes:W,attributeDivisors:z,object:y,attributes:{},index:null}}function p(y,S,W,z){let $=o.attributes,ee=S.attributes,V=0,ie=W.getAttributes();for(let j in ie)if(ie[j].location>=0){let me=$[j],be=ee[j];if(be===void 0&&(j==="instanceMatrix"&&y.instanceMatrix&&(be=y.instanceMatrix),j==="instanceColor"&&y.instanceColor&&(be=y.instanceColor)),me===void 0||me.attribute!==be||be&&me.data!==be.data)return!0;V++}return o.attributesNum!==V||o.index!==z}function v(y,S,W,z){let $={},ee=S.attributes,V=0,ie=W.getAttributes();for(let j in ie)if(ie[j].location>=0){let me=ee[j];me===void 0&&(j==="instanceMatrix"&&y.instanceMatrix&&(me=y.instanceMatrix),j==="instanceColor"&&y.instanceColor&&(me=y.instanceColor));let be={};be.attribute=me,me&&me.data&&(be.data=me.data),$[j]=be,V++}o.attributes=$,o.attributesNum=V,o.index=z}function E(){let y=o.newAttributes;for(let S=0,W=y.length;S<W;S++)y[S]=0}function m(y){g(y,0)}function g(y,S){let W=o.newAttributes,z=o.enabledAttributes,$=o.attributeDivisors;W[y]=1,z[y]===0&&(n.enableVertexAttribArray(y),z[y]=1),$[y]!==S&&(n.vertexAttribDivisor(y,S),$[y]=S)}function C(){let y=o.newAttributes,S=o.enabledAttributes;for(let W=0,z=S.length;W<z;W++)S[W]!==y[W]&&(n.disableVertexAttribArray(W),S[W]=0)}function M(y,S,W,z,$,ee,V){V===!0?n.vertexAttribIPointer(y,S,W,$,ee):n.vertexAttribPointer(y,S,W,z,$,ee)}function I(y,S,W,z){E();let $=z.attributes,ee=W.getAttributes(),V=S.defaultAttributeValues;for(let ie in ee){let j=ee[ie];if(j.location>=0){let pe=$[ie];if(pe===void 0&&(ie==="instanceMatrix"&&y.instanceMatrix&&(pe=y.instanceMatrix),ie==="instanceColor"&&y.instanceColor&&(pe=y.instanceColor)),pe!==void 0){let me=pe.normalized,be=pe.itemSize,it=e.get(pe);if(it===void 0)continue;let ut=it.buffer,q=it.type,te=it.bytesPerElement,Ee=q===n.INT||q===n.UNSIGNED_INT||pe.gpuType===sm;if(pe.isInterleavedBufferAttribute){let ge=pe.data,He=ge.stride,Pe=pe.offset;if(ge.isInstancedInterleavedBuffer){for(let Ye=0;Ye<j.locationSize;Ye++)g(j.location+Ye,ge.meshPerAttribute);y.isInstancedMesh!==!0&&z._maxInstanceCount===void 0&&(z._maxInstanceCount=ge.meshPerAttribute*ge.count)}else for(let Ye=0;Ye<j.locationSize;Ye++)m(j.location+Ye);n.bindBuffer(n.ARRAY_BUFFER,ut);for(let Ye=0;Ye<j.locationSize;Ye++)M(j.location+Ye,be/j.locationSize,q,me,He*te,(Pe+be/j.locationSize*Ye)*te,Ee)}else{if(pe.isInstancedBufferAttribute){for(let ge=0;ge<j.locationSize;ge++)g(j.location+ge,pe.meshPerAttribute);y.isInstancedMesh!==!0&&z._maxInstanceCount===void 0&&(z._maxInstanceCount=pe.meshPerAttribute*pe.count)}else for(let ge=0;ge<j.locationSize;ge++)m(j.location+ge);n.bindBuffer(n.ARRAY_BUFFER,ut);for(let ge=0;ge<j.locationSize;ge++)M(j.location+ge,be/j.locationSize,q,me,be*te,be/j.locationSize*ge*te,Ee)}}else if(V!==void 0){let me=V[ie];if(me!==void 0)switch(me.length){case 2:n.vertexAttrib2fv(j.location,me);break;case 3:n.vertexAttrib3fv(j.location,me);break;case 4:n.vertexAttrib4fv(j.location,me);break;default:n.vertexAttrib1fv(j.location,me)}}}}C()}function B(){H();for(let y in i){let S=i[y];for(let W in S){let z=S[W];for(let $ in z)u(z[$].object),delete z[$];delete S[W]}delete i[y]}}function N(y){if(i[y.id]===void 0)return;let S=i[y.id];for(let W in S){let z=S[W];for(let $ in z)u(z[$].object),delete z[$];delete S[W]}delete i[y.id]}function A(y){for(let S in i){let W=i[S];if(W[y.id]===void 0)continue;let z=W[y.id];for(let $ in z)u(z[$].object),delete z[$];delete W[y.id]}}function H(){se(),s=!0,o!==r&&(o=r,l(o.object))}function se(){r.geometry=null,r.program=null,r.wireframe=!1}return{setup:a,reset:H,resetDefaultState:se,dispose:B,releaseStatesOfGeometry:N,releaseStatesOfProgram:A,initAttributes:E,enableAttribute:m,disableUnusedAttributes:C}}function GA(n,e,t){let i;function r(l){i=l}function o(l,u){n.drawArrays(i,l,u),t.update(u,i,1)}function s(l,u,f){f!==0&&(n.drawArraysInstanced(i,l,u,f),t.update(u,i,f))}function a(l,u,f){if(f===0)return;e.get("WEBGL_multi_draw").multiDrawArraysWEBGL(i,l,0,u,0,f);let p=0;for(let v=0;v<f;v++)p+=u[v];t.update(p,i,1)}function c(l,u,f,h){if(f===0)return;let p=e.get("WEBGL_multi_draw");if(p===null)for(let v=0;v<l.length;v++)s(l[v],u[v],h[v]);else{p.multiDrawArraysInstancedWEBGL(i,l,0,u,0,h,0,f);let v=0;for(let E=0;E<f;E++)v+=u[E];for(let E=0;E<h.length;E++)t.update(v,i,h[E])}}this.setMode=r,this.render=o,this.renderInstances=s,this.renderMultiDraw=a,this.renderMultiDrawInstances=c}function jA(n,e,t,i){let r;function o(){if(r!==void 0)return r;if(e.has("EXT_texture_filter_anisotropic")===!0){let A=e.get("EXT_texture_filter_anisotropic");r=n.getParameter(A.MAX_TEXTURE_MAX_ANISOTROPY_EXT)}else r=0;return r}function s(A){return!(A!==Kn&&i.convert(A)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_FORMAT))}function a(A){let H=A===la&&(e.has("EXT_color_buffer_half_float")||e.has("EXT_color_buffer_float"));return!(A!==Fi&&i.convert(A)!==n.getParameter(n.IMPLEMENTATION_COLOR_READ_TYPE)&&A!==Li&&!H)}function c(A){if(A==="highp"){if(n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.HIGH_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.HIGH_FLOAT).precision>0)return"highp";A="mediump"}return A==="mediump"&&n.getShaderPrecisionFormat(n.VERTEX_SHADER,n.MEDIUM_FLOAT).precision>0&&n.getShaderPrecisionFormat(n.FRAGMENT_SHADER,n.MEDIUM_FLOAT).precision>0?"mediump":"lowp"}let l=t.precision!==void 0?t.precision:"highp",u=c(l);u!==l&&(console.warn("THREE.WebGLRenderer:",l,"not supported, using",u,"instead."),l=u);let f=t.logarithmicDepthBuffer===!0,h=t.reverseDepthBuffer===!0&&e.has("EXT_clip_control");if(h===!0){let A=e.get("EXT_clip_control");A.clipControlEXT(A.LOWER_LEFT_EXT,A.ZERO_TO_ONE_EXT)}let p=n.getParameter(n.MAX_TEXTURE_IMAGE_UNITS),v=n.getParameter(n.MAX_VERTEX_TEXTURE_IMAGE_UNITS),E=n.getParameter(n.MAX_TEXTURE_SIZE),m=n.getParameter(n.MAX_CUBE_MAP_TEXTURE_SIZE),g=n.getParameter(n.MAX_VERTEX_ATTRIBS),C=n.getParameter(n.MAX_VERTEX_UNIFORM_VECTORS),M=n.getParameter(n.MAX_VARYING_VECTORS),I=n.getParameter(n.MAX_FRAGMENT_UNIFORM_VECTORS),B=v>0,N=n.getParameter(n.MAX_SAMPLES);return{isWebGL2:!0,getMaxAnisotropy:o,getMaxPrecision:c,textureFormatReadable:s,textureTypeReadable:a,precision:l,logarithmicDepthBuffer:f,reverseDepthBuffer:h,maxTextures:p,maxVertexTextures:v,maxTextureSize:E,maxCubemapSize:m,maxAttributes:g,maxVertexUniforms:C,maxVaryings:M,maxFragmentUniforms:I,vertexTextures:B,maxSamples:N}}function WA(n){let e=this,t=null,i=0,r=!1,o=!1,s=new Pi,a=new Ge,c={value:null,needsUpdate:!1};this.uniform=c,this.numPlanes=0,this.numIntersection=0,this.init=function(f,h){let p=f.length!==0||h||i!==0||r;return r=h,i=f.length,p},this.beginShadows=function(){o=!0,u(null)},this.endShadows=function(){o=!1},this.setGlobalState=function(f,h){t=u(f,h,0)},this.setState=function(f,h,p){let v=f.clippingPlanes,E=f.clipIntersection,m=f.clipShadows,g=n.get(f);if(!r||v===null||v.length===0||o&&!m)o?u(null):l();else{let C=o?0:i,M=C*4,I=g.clippingState||null;c.value=I,I=u(v,h,M,p);for(let B=0;B!==M;++B)I[B]=t[B];g.clippingState=I,this.numIntersection=E?this.numPlanes:0,this.numPlanes+=C}};function l(){c.value!==t&&(c.value=t,c.needsUpdate=i>0),e.numPlanes=i,e.numIntersection=0}function u(f,h,p,v){let E=f!==null?f.length:0,m=null;if(E!==0){if(m=c.value,v!==!0||m===null){let g=p+E*4,C=h.matrixWorldInverse;a.getNormalMatrix(C),(m===null||m.length<g)&&(m=new Float32Array(g));for(let M=0,I=p;M!==E;++M,I+=4)s.copy(f[M]).applyMatrix4(C,a),s.normal.toArray(m,I),m[I+3]=s.constant}c.value=m,c.needsUpdate=!0}return e.numPlanes=E,e.numIntersection=0,m}}function $A(n){let e=new WeakMap;function t(s,a){return a===Jh?s.mapping=es:a===Qh&&(s.mapping=ts),s}function i(s){if(s&&s.isTexture){let a=s.mapping;if(a===Jh||a===Qh)if(e.has(s)){let c=e.get(s).texture;return t(c,s.mapping)}else{let c=s.image;if(c&&c.height>0){let l=new Lp(c.height);return l.fromEquirectangularTexture(n,s),e.set(s,l),s.addEventListener("dispose",r),t(l.texture,s.mapping)}else return null}}return s}function r(s){let a=s.target;a.removeEventListener("dispose",r);let c=e.get(a);c!==void 0&&(e.delete(a),c.dispose())}function o(){e=new WeakMap}return{get:i,dispose:o}}var Vl=class extends Ul{constructor(e=-1,t=1,i=1,r=-1,o=.1,s=2e3){super(),this.isOrthographicCamera=!0,this.type="OrthographicCamera",this.zoom=1,this.view=null,this.left=e,this.right=t,this.top=i,this.bottom=r,this.near=o,this.far=s,this.updateProjectionMatrix()}copy(e,t){return super.copy(e,t),this.left=e.left,this.right=e.right,this.top=e.top,this.bottom=e.bottom,this.near=e.near,this.far=e.far,this.zoom=e.zoom,this.view=e.view===null?null:Object.assign({},e.view),this}setViewOffset(e,t,i,r,o,s){this.view===null&&(this.view={enabled:!0,fullWidth:1,fullHeight:1,offsetX:0,offsetY:0,width:1,height:1}),this.view.enabled=!0,this.view.fullWidth=e,this.view.fullHeight=t,this.view.offsetX=i,this.view.offsetY=r,this.view.width=o,this.view.height=s,this.updateProjectionMatrix()}clearViewOffset(){this.view!==null&&(this.view.enabled=!1),this.updateProjectionMatrix()}updateProjectionMatrix(){let e=(this.right-this.left)/(2*this.zoom),t=(this.top-this.bottom)/(2*this.zoom),i=(this.right+this.left)/2,r=(this.top+this.bottom)/2,o=i-e,s=i+e,a=r+t,c=r-t;if(this.view!==null&&this.view.enabled){let l=(this.right-this.left)/this.view.fullWidth/this.zoom,u=(this.top-this.bottom)/this.view.fullHeight/this.zoom;o+=l*this.view.offsetX,s=o+l*this.view.width,a-=u*this.view.offsetY,c=a-u*this.view.height}this.projectionMatrix.makeOrthographic(o,s,a,c,this.near,this.far,this.coordinateSystem),this.projectionMatrixInverse.copy(this.projectionMatrix).invert()}toJSON(e){let t=super.toJSON(e);return t.object.zoom=this.zoom,t.object.left=this.left,t.object.right=this.right,t.object.top=this.top,t.object.bottom=this.bottom,t.object.near=this.near,t.object.far=this.far,this.view!==null&&(t.object.view=Object.assign({},this.view)),t}},Xo=4,u0=[.125,.215,.35,.446,.526,.582],zr=20,kh=new Vl,d0=new Qe,Fh=null,Uh=0,Bh=0,Hh=!1,Br=(1+Math.sqrt(5))/2,qo=1/Br,f0=[new k(-Br,qo,0),new k(Br,qo,0),new k(-qo,0,Br),new k(qo,0,Br),new k(0,Br,-qo),new k(0,Br,qo),new k(-1,1,-1),new k(1,1,-1),new k(-1,1,1),new k(1,1,1)],zl=class{constructor(e){this._renderer=e,this._pingPongRenderTarget=null,this._lodMax=0,this._cubeSize=0,this._lodPlanes=[],this._sizeLods=[],this._sigmas=[],this._blurMaterial=null,this._cubemapMaterial=null,this._equirectMaterial=null,this._compileMaterial(this._blurMaterial)}fromScene(e,t=0,i=.1,r=100){Fh=this._renderer.getRenderTarget(),Uh=this._renderer.getActiveCubeFace(),Bh=this._renderer.getActiveMipmapLevel(),Hh=this._renderer.xr.enabled,this._renderer.xr.enabled=!1,this._setSize(256);let o=this._allocateTargets();return o.depthBuffer=!0,this._sceneToCubeUV(e,i,r,o),t>0&&this._blur(o,0,0,t),this._applyPMREM(o),this._cleanup(o),o}fromEquirectangular(e,t=null){return this._fromTexture(e,t)}fromCubemap(e,t=null){return this._fromTexture(e,t)}compileCubemapShader(){this._cubemapMaterial===null&&(this._cubemapMaterial=m0(),this._compileMaterial(this._cubemapMaterial))}compileEquirectangularShader(){this._equirectMaterial===null&&(this._equirectMaterial=p0(),this._compileMaterial(this._equirectMaterial))}dispose(){this._dispose(),this._cubemapMaterial!==null&&this._cubemapMaterial.dispose(),this._equirectMaterial!==null&&this._equirectMaterial.dispose()}_setSize(e){this._lodMax=Math.floor(Math.log2(e)),this._cubeSize=Math.pow(2,this._lodMax)}_dispose(){this._blurMaterial!==null&&this._blurMaterial.dispose(),this._pingPongRenderTarget!==null&&this._pingPongRenderTarget.dispose();for(let e=0;e<this._lodPlanes.length;e++)this._lodPlanes[e].dispose()}_cleanup(e){this._renderer.setRenderTarget(Fh,Uh,Bh),this._renderer.xr.enabled=Hh,e.scissorTest=!1,yl(e,0,0,e.width,e.height)}_fromTexture(e,t){e.mapping===es||e.mapping===ts?this._setSize(e.image.length===0?16:e.image[0].width||e.image[0].image.width):this._setSize(e.image.width/4),Fh=this._renderer.getRenderTarget(),Uh=this._renderer.getActiveCubeFace(),Bh=this._renderer.getActiveMipmapLevel(),Hh=this._renderer.xr.enabled,this._renderer.xr.enabled=!1;let i=t||this._allocateTargets();return this._textureToCubeUV(e,i),this._applyPMREM(i),this._cleanup(i),i}_allocateTargets(){let e=3*Math.max(this._cubeSize,112),t=4*this._cubeSize,i={magFilter:Zn,minFilter:Zn,generateMipmaps:!1,type:la,format:Kn,colorSpace:ar,depthBuffer:!1},r=h0(e,t,i);if(this._pingPongRenderTarget===null||this._pingPongRenderTarget.width!==e||this._pingPongRenderTarget.height!==t){this._pingPongRenderTarget!==null&&this._dispose(),this._pingPongRenderTarget=h0(e,t,i);let{_lodMax:o}=this;({sizeLods:this._sizeLods,lodPlanes:this._lodPlanes,sigmas:this._sigmas}=qA(o)),this._blurMaterial=XA(o,e,t)}return r}_compileMaterial(e){let t=new dn(this._lodPlanes[0],e);this._renderer.compile(t,kh)}_sceneToCubeUV(e,t,i,r){let a=new nn(90,1,t,i),c=[1,-1,1,1,1,1],l=[1,1,1,-1,-1,-1],u=this._renderer,f=u.autoClear,h=u.toneMapping;u.getClearColor(d0),u.toneMapping=ir,u.autoClear=!1;let p=new Ol({name:"PMREM.Background",side:fn,depthWrite:!1,depthTest:!1}),v=new dn(new Xr,p),E=!1,m=e.background;m?m.isColor&&(p.color.copy(m),e.background=null,E=!0):(p.color.copy(d0),E=!0);for(let g=0;g<6;g++){let C=g%3;C===0?(a.up.set(0,c[g],0),a.lookAt(l[g],0,0)):C===1?(a.up.set(0,0,c[g]),a.lookAt(0,l[g],0)):(a.up.set(0,c[g],0),a.lookAt(0,0,l[g]));let M=this._cubeSize;yl(r,C*M,g>2?M:0,M,M),u.setRenderTarget(r),E&&u.render(v,a),u.render(e,a)}v.geometry.dispose(),v.material.dispose(),u.toneMapping=h,u.autoClear=f,e.background=m}_textureToCubeUV(e,t){let i=this._renderer,r=e.mapping===es||e.mapping===ts;r?(this._cubemapMaterial===null&&(this._cubemapMaterial=m0()),this._cubemapMaterial.uniforms.flipEnvMap.value=e.isRenderTargetTexture===!1?-1:1):this._equirectMaterial===null&&(this._equirectMaterial=p0());let o=r?this._cubemapMaterial:this._equirectMaterial,s=new dn(this._lodPlanes[0],o),a=o.uniforms;a.envMap.value=e;let c=this._cubeSize;yl(t,0,0,3*c,2*c),i.setRenderTarget(t),i.render(s,kh)}_applyPMREM(e){let t=this._renderer,i=t.autoClear;t.autoClear=!1;let r=this._lodPlanes.length;for(let o=1;o<r;o++){let s=Math.sqrt(this._sigmas[o]*this._sigmas[o]-this._sigmas[o-1]*this._sigmas[o-1]),a=f0[(r-o-1)%f0.length];this._blur(e,o-1,o,s,a)}t.autoClear=i}_blur(e,t,i,r,o){let s=this._pingPongRenderTarget;this._halfBlur(e,s,t,i,r,"latitudinal",o),this._halfBlur(s,e,i,i,r,"longitudinal",o)}_halfBlur(e,t,i,r,o,s,a){let c=this._renderer,l=this._blurMaterial;s!=="latitudinal"&&s!=="longitudinal"&&console.error("blur direction must be either latitudinal or longitudinal!");let u=3,f=new dn(this._lodPlanes[r],l),h=l.uniforms,p=this._sizeLods[i]-1,v=isFinite(o)?Math.PI/(2*p):2*Math.PI/(2*zr-1),E=o/v,m=isFinite(o)?1+Math.floor(u*E):zr;m>zr&&console.warn(`sigmaRadians, ${o}, is too large and will clip, as it requested ${m} samples when the maximum is set to ${zr}`);let g=[],C=0;for(let A=0;A<zr;++A){let H=A/E,se=Math.exp(-H*H/2);g.push(se),A===0?C+=se:A<m&&(C+=2*se)}for(let A=0;A<g.length;A++)g[A]=g[A]/C;h.envMap.value=e.texture,h.samples.value=m,h.weights.value=g,h.latitudinal.value=s==="latitudinal",a&&(h.poleAxis.value=a);let{_lodMax:M}=this;h.dTheta.value=v,h.mipInt.value=M-i;let I=this._sizeLods[r],B=3*I*(r>M-Xo?r-M+Xo:0),N=4*(this._cubeSize-I);yl(t,B,N,3*I,2*I),c.setRenderTarget(t),c.render(f,kh)}};function qA(n){let e=[],t=[],i=[],r=n,o=n-Xo+1+u0.length;for(let s=0;s<o;s++){let a=Math.pow(2,r);t.push(a);let c=1/a;s>n-Xo?c=u0[s-n+Xo-1]:s===0&&(c=0),i.push(c);let l=1/(a-2),u=-l,f=1+l,h=[u,u,f,u,f,f,u,u,f,f,u,f],p=6,v=6,E=3,m=2,g=1,C=new Float32Array(E*v*p),M=new Float32Array(m*v*p),I=new Float32Array(g*v*p);for(let N=0;N<p;N++){let A=N%3*2/3-1,H=N>2?0:-1,se=[A,H,0,A+2/3,H,0,A+2/3,H+1,0,A,H,0,A+2/3,H+1,0,A,H+1,0];C.set(se,E*v*N),M.set(h,m*v*N);let y=[N,N,N,N,N,N];I.set(y,g*v*N)}let B=new Bi;B.setAttribute("position",new hn(C,E)),B.setAttribute("uv",new hn(M,m)),B.setAttribute("faceIndex",new hn(I,g)),e.push(B),r>Xo&&r--}return{lodPlanes:e,sizeLods:t,sigmas:i}}function h0(n,e,t){let i=new Ui(n,e,t);return i.texture.mapping=Jl,i.texture.name="PMREM.cubeUv",i.scissorTest=!0,i}function yl(n,e,t,i,r){n.viewport.set(e,t,i,r),n.scissor.set(e,t,i,r)}function XA(n,e,t){let i=new Float32Array(zr),r=new k(0,1,0);return new ui({name:"SphericalGaussianBlur",defines:{n:zr,CUBEUV_TEXEL_WIDTH:1/e,CUBEUV_TEXEL_HEIGHT:1/t,CUBEUV_MAX_MIP:`${n}.0`},uniforms:{envMap:{value:null},samples:{value:1},weights:{value:i},latitudinal:{value:!1},dTheta:{value:0},mipInt:{value:0},poleAxis:{value:r}},vertexShader:hm(),fragmentShader:`

			precision mediump float;
			precision mediump int;

			varying vec3 vOutputDirection;

			uniform sampler2D envMap;
			uniform int samples;
			uniform float weights[ n ];
			uniform bool latitudinal;
			uniform float dTheta;
			uniform float mipInt;
			uniform vec3 poleAxis;

			#define ENVMAP_TYPE_CUBE_UV
			#include <cube_uv_reflection_fragment>

			vec3 getSample( float theta, vec3 axis ) {

				float cosTheta = cos( theta );
				// Rodrigues' axis-angle rotation
				vec3 sampleDirection = vOutputDirection * cosTheta
					+ cross( axis, vOutputDirection ) * sin( theta )
					+ axis * dot( axis, vOutputDirection ) * ( 1.0 - cosTheta );

				return bilinearCubeUV( envMap, sampleDirection, mipInt );

			}

			void main() {

				vec3 axis = latitudinal ? poleAxis : cross( poleAxis, vOutputDirection );

				if ( all( equal( axis, vec3( 0.0 ) ) ) ) {

					axis = vec3( vOutputDirection.z, 0.0, - vOutputDirection.x );

				}

				axis = normalize( axis );

				gl_FragColor = vec4( 0.0, 0.0, 0.0, 1.0 );
				gl_FragColor.rgb += weights[ 0 ] * getSample( 0.0, axis );

				for ( int i = 1; i < n; i++ ) {

					if ( i >= samples ) {

						break;

					}

					float theta = dTheta * float( i );
					gl_FragColor.rgb += weights[ i ] * getSample( -1.0 * theta, axis );
					gl_FragColor.rgb += weights[ i ] * getSample( theta, axis );

				}

			}
		`,blending:nr,depthTest:!1,depthWrite:!1})}function p0(){return new ui({name:"EquirectangularToCubeUV",uniforms:{envMap:{value:null}},vertexShader:hm(),fragmentShader:`

			precision mediump float;
			precision mediump int;

			varying vec3 vOutputDirection;

			uniform sampler2D envMap;

			#include <common>

			void main() {

				vec3 outputDirection = normalize( vOutputDirection );
				vec2 uv = equirectUv( outputDirection );

				gl_FragColor = vec4( texture2D ( envMap, uv ).rgb, 1.0 );

			}
		`,blending:nr,depthTest:!1,depthWrite:!1})}function m0(){return new ui({name:"CubemapToCubeUV",uniforms:{envMap:{value:null},flipEnvMap:{value:-1}},vertexShader:hm(),fragmentShader:`

			precision mediump float;
			precision mediump int;

			uniform float flipEnvMap;

			varying vec3 vOutputDirection;

			uniform samplerCube envMap;

			void main() {

				gl_FragColor = textureCube( envMap, vec3( flipEnvMap * vOutputDirection.x, vOutputDirection.yz ) );

			}
		`,blending:nr,depthTest:!1,depthWrite:!1})}function hm(){return`

		precision mediump float;
		precision mediump int;

		attribute float faceIndex;

		varying vec3 vOutputDirection;

		// RH coordinate system; PMREM face-indexing convention
		vec3 getDirection( vec2 uv, float face ) {

			uv = 2.0 * uv - 1.0;

			vec3 direction = vec3( uv, 1.0 );

			if ( face == 0.0 ) {

				direction = direction.zyx; // ( 1, v, u ) pos x

			} else if ( face == 1.0 ) {

				direction = direction.xzy;
				direction.xz *= -1.0; // ( -u, 1, -v ) pos y

			} else if ( face == 2.0 ) {

				direction.x *= -1.0; // ( -u, v, 1 ) pos z

			} else if ( face == 3.0 ) {

				direction = direction.zyx;
				direction.xz *= -1.0; // ( -1, v, -u ) neg x

			} else if ( face == 4.0 ) {

				direction = direction.xzy;
				direction.xy *= -1.0; // ( -u, -1, v ) neg y

			} else if ( face == 5.0 ) {

				direction.z *= -1.0; // ( u, v, -1 ) neg z

			}

			return direction;

		}

		void main() {

			vOutputDirection = getDirection( uv, faceIndex );
			gl_Position = vec4( position, 1.0 );

		}
	`}function YA(n){let e=new WeakMap,t=null;function i(a){if(a&&a.isTexture){let c=a.mapping,l=c===Jh||c===Qh,u=c===es||c===ts;if(l||u){let f=e.get(a),h=f!==void 0?f.texture.pmremVersion:0;if(a.isRenderTargetTexture&&a.pmremVersion!==h)return t===null&&(t=new zl(n)),f=l?t.fromEquirectangular(a,f):t.fromCubemap(a,f),f.texture.pmremVersion=a.pmremVersion,e.set(a,f),f.texture;if(f!==void 0)return f.texture;{let p=a.image;return l&&p&&p.height>0||u&&p&&r(p)?(t===null&&(t=new zl(n)),f=l?t.fromEquirectangular(a):t.fromCubemap(a),f.texture.pmremVersion=a.pmremVersion,e.set(a,f),a.addEventListener("dispose",o),f.texture):null}}}return a}function r(a){let c=0,l=6;for(let u=0;u<l;u++)a[u]!==void 0&&c++;return c===l}function o(a){let c=a.target;c.removeEventListener("dispose",o);let l=e.get(c);l!==void 0&&(e.delete(c),l.dispose())}function s(){e=new WeakMap,t!==null&&(t.dispose(),t=null)}return{get:i,dispose:s}}function ZA(n){let e={};function t(i){if(e[i]!==void 0)return e[i];let r;switch(i){case"WEBGL_depth_texture":r=n.getExtension("WEBGL_depth_texture")||n.getExtension("MOZ_WEBGL_depth_texture")||n.getExtension("WEBKIT_WEBGL_depth_texture");break;case"EXT_texture_filter_anisotropic":r=n.getExtension("EXT_texture_filter_anisotropic")||n.getExtension("MOZ_EXT_texture_filter_anisotropic")||n.getExtension("WEBKIT_EXT_texture_filter_anisotropic");break;case"WEBGL_compressed_texture_s3tc":r=n.getExtension("WEBGL_compressed_texture_s3tc")||n.getExtension("MOZ_WEBGL_compressed_texture_s3tc")||n.getExtension("WEBKIT_WEBGL_compressed_texture_s3tc");break;case"WEBGL_compressed_texture_pvrtc":r=n.getExtension("WEBGL_compressed_texture_pvrtc")||n.getExtension("WEBKIT_WEBGL_compressed_texture_pvrtc");break;default:r=n.getExtension(i)}return e[i]=r,r}return{has:function(i){return t(i)!==null},init:function(){t("EXT_color_buffer_float"),t("WEBGL_clip_cull_distance"),t("OES_texture_float_linear"),t("EXT_color_buffer_half_float"),t("WEBGL_multisampled_render_to_texture"),t("WEBGL_render_shared_exponent")},get:function(i){let r=t(i);return r===null&&Tl("THREE.WebGLRenderer: "+i+" extension not supported."),r}}}function KA(n,e,t,i){let r={},o=new WeakMap;function s(f){let h=f.target;h.index!==null&&e.remove(h.index);for(let v in h.attributes)e.remove(h.attributes[v]);for(let v in h.morphAttributes){let E=h.morphAttributes[v];for(let m=0,g=E.length;m<g;m++)e.remove(E[m])}h.removeEventListener("dispose",s),delete r[h.id];let p=o.get(h);p&&(e.remove(p),o.delete(h)),i.releaseStatesOfGeometry(h),h.isInstancedBufferGeometry===!0&&delete h._maxInstanceCount,t.memory.geometries--}function a(f,h){return r[h.id]===!0||(h.addEventListener("dispose",s),r[h.id]=!0,t.memory.geometries++),h}function c(f){let h=f.attributes;for(let v in h)e.update(h[v],n.ARRAY_BUFFER);let p=f.morphAttributes;for(let v in p){let E=p[v];for(let m=0,g=E.length;m<g;m++)e.update(E[m],n.ARRAY_BUFFER)}}function l(f){let h=[],p=f.index,v=f.attributes.position,E=0;if(p!==null){let C=p.array;E=p.version;for(let M=0,I=C.length;M<I;M+=3){let B=C[M+0],N=C[M+1],A=C[M+2];h.push(B,N,N,A,A,B)}}else if(v!==void 0){let C=v.array;E=v.version;for(let M=0,I=C.length/3-1;M<I;M+=3){let B=M+0,N=M+1,A=M+2;h.push(B,N,N,A,A,B)}}else return;let m=new(ex(h)?Fl:kl)(h,1);m.version=E;let g=o.get(f);g&&e.remove(g),o.set(f,m)}function u(f){let h=o.get(f);if(h){let p=f.index;p!==null&&h.version<p.version&&l(f)}else l(f);return o.get(f)}return{get:a,update:c,getWireframeAttribute:u}}function JA(n,e,t){let i;function r(h){i=h}let o,s;function a(h){o=h.type,s=h.bytesPerElement}function c(h,p){n.drawElements(i,p,o,h*s),t.update(p,i,1)}function l(h,p,v){v!==0&&(n.drawElementsInstanced(i,p,o,h*s,v),t.update(p,i,v))}function u(h,p,v){if(v===0)return;e.get("WEBGL_multi_draw").multiDrawElementsWEBGL(i,p,0,o,h,0,v);let m=0;for(let g=0;g<v;g++)m+=p[g];t.update(m,i,1)}function f(h,p,v,E){if(v===0)return;let m=e.get("WEBGL_multi_draw");if(m===null)for(let g=0;g<h.length;g++)l(h[g]/s,p[g],E[g]);else{m.multiDrawElementsInstancedWEBGL(i,p,0,o,h,0,E,0,v);let g=0;for(let C=0;C<v;C++)g+=p[C];for(let C=0;C<E.length;C++)t.update(g,i,E[C])}}this.setMode=r,this.setIndex=a,this.render=c,this.renderInstances=l,this.renderMultiDraw=u,this.renderMultiDrawInstances=f}function QA(n){let e={geometries:0,textures:0},t={frame:0,calls:0,triangles:0,points:0,lines:0};function i(o,s,a){switch(t.calls++,s){case n.TRIANGLES:t.triangles+=a*(o/3);break;case n.LINES:t.lines+=a*(o/2);break;case n.LINE_STRIP:t.lines+=a*(o-1);break;case n.LINE_LOOP:t.lines+=a*o;break;case n.POINTS:t.points+=a*o;break;default:console.error("THREE.WebGLInfo: Unknown draw mode:",s);break}}function r(){t.calls=0,t.triangles=0,t.points=0,t.lines=0}return{memory:e,render:t,programs:null,autoReset:!0,reset:r,update:i}}function eD(n,e,t){let i=new WeakMap,r=new At;function o(s,a,c){let l=s.morphTargetInfluences,u=a.morphAttributes.position||a.morphAttributes.normal||a.morphAttributes.color,f=u!==void 0?u.length:0,h=i.get(a);if(h===void 0||h.count!==f){let se=function(){A.dispose(),i.delete(a),a.removeEventListener("dispose",se)};h!==void 0&&h.texture.dispose();let p=a.morphAttributes.position!==void 0,v=a.morphAttributes.normal!==void 0,E=a.morphAttributes.color!==void 0,m=a.morphAttributes.position||[],g=a.morphAttributes.normal||[],C=a.morphAttributes.color||[],M=0;p===!0&&(M=1),v===!0&&(M=2),E===!0&&(M=3);let I=a.attributes.position.count*M,B=1;I>e.maxTextureSize&&(B=Math.ceil(I/e.maxTextureSize),I=e.maxTextureSize);let N=new Float32Array(I*B*4*f),A=new Pl(N,I,B,f);A.type=Li,A.needsUpdate=!0;let H=M*4;for(let y=0;y<f;y++){let S=m[y],W=g[y],z=C[y],$=I*B*4*y;for(let ee=0;ee<S.count;ee++){let V=ee*H;p===!0&&(r.fromBufferAttribute(S,ee),N[$+V+0]=r.x,N[$+V+1]=r.y,N[$+V+2]=r.z,N[$+V+3]=0),v===!0&&(r.fromBufferAttribute(W,ee),N[$+V+4]=r.x,N[$+V+5]=r.y,N[$+V+6]=r.z,N[$+V+7]=0),E===!0&&(r.fromBufferAttribute(z,ee),N[$+V+8]=r.x,N[$+V+9]=r.y,N[$+V+10]=r.z,N[$+V+11]=z.itemSize===4?r.w:1)}}h={count:f,texture:A,size:new nt(I,B)},i.set(a,h),a.addEventListener("dispose",se)}if(s.isInstancedMesh===!0&&s.morphTexture!==null)c.getUniforms().setValue(n,"morphTexture",s.morphTexture,t);else{let p=0;for(let E=0;E<l.length;E++)p+=l[E];let v=a.morphTargetsRelative?1:1-p;c.getUniforms().setValue(n,"morphTargetBaseInfluence",v),c.getUniforms().setValue(n,"morphTargetInfluences",l)}c.getUniforms().setValue(n,"morphTargetsTexture",h.texture,t),c.getUniforms().setValue(n,"morphTargetsTextureSize",h.size)}return{update:o}}function tD(n,e,t,i){let r=new WeakMap;function o(c){let l=i.render.frame,u=c.geometry,f=e.get(c,u);if(r.get(f)!==l&&(e.update(f),r.set(f,l)),c.isInstancedMesh&&(c.hasEventListener("dispose",a)===!1&&c.addEventListener("dispose",a),r.get(c)!==l&&(t.update(c.instanceMatrix,n.ARRAY_BUFFER),c.instanceColor!==null&&t.update(c.instanceColor,n.ARRAY_BUFFER),r.set(c,l))),c.isSkinnedMesh){let h=c.skeleton;r.get(h)!==l&&(h.update(),r.set(h,l))}return f}function s(){r=new WeakMap}function a(c){let l=c.target;l.removeEventListener("dispose",a),t.remove(l.instanceMatrix),l.instanceColor!==null&&t.remove(l.instanceColor)}return{update:o,dispose:s}}var Gl=class extends Cn{constructor(e,t,i,r,o,s,a,c,l,u=Zo){if(u!==Zo&&u!==is)throw new Error("DepthTexture format must be either THREE.DepthFormat or THREE.DepthStencilFormat");i===void 0&&u===Zo&&(i=Wr),i===void 0&&u===is&&(i=ns),super(null,r,o,s,a,c,u,i,l),this.isDepthTexture=!0,this.image={width:e,height:t},this.magFilter=a!==void 0?a:On,this.minFilter=c!==void 0?c:On,this.flipY=!1,this.generateMipmaps=!1,this.compareFunction=null}copy(e){return super.copy(e),this.compareFunction=e.compareFunction,this}toJSON(e){let t=super.toJSON(e);return this.compareFunction!==null&&(t.compareFunction=this.compareFunction),t}},rx=new Cn,g0=new Gl(1,1),ox=new Pl,sx=new Np,ax=new Bl,v0=[],y0=[],_0=new Float32Array(16),x0=new Float32Array(9),E0=new Float32Array(4);function as(n,e,t){let i=n[0];if(i<=0||i>0)return n;let r=e*t,o=v0[r];if(o===void 0&&(o=new Float32Array(r),v0[r]=o),e!==0){i.toArray(o,0);for(let s=1,a=0;s!==e;++s)a+=t,n[s].toArray(o,a)}return o}function Ut(n,e){if(n.length!==e.length)return!1;for(let t=0,i=n.length;t<i;t++)if(n[t]!==e[t])return!1;return!0}function Bt(n,e){for(let t=0,i=e.length;t<i;t++)n[t]=e[t]}function eu(n,e){let t=y0[e];t===void 0&&(t=new Int32Array(e),y0[e]=t);for(let i=0;i!==e;++i)t[i]=n.allocateTextureUnit();return t}function nD(n,e){let t=this.cache;t[0]!==e&&(n.uniform1f(this.addr,e),t[0]=e)}function iD(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2f(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(Ut(t,e))return;n.uniform2fv(this.addr,e),Bt(t,e)}}function rD(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3f(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else if(e.r!==void 0)(t[0]!==e.r||t[1]!==e.g||t[2]!==e.b)&&(n.uniform3f(this.addr,e.r,e.g,e.b),t[0]=e.r,t[1]=e.g,t[2]=e.b);else{if(Ut(t,e))return;n.uniform3fv(this.addr,e),Bt(t,e)}}function oD(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4f(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(Ut(t,e))return;n.uniform4fv(this.addr,e),Bt(t,e)}}function sD(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(Ut(t,e))return;n.uniformMatrix2fv(this.addr,!1,e),Bt(t,e)}else{if(Ut(t,i))return;E0.set(i),n.uniformMatrix2fv(this.addr,!1,E0),Bt(t,i)}}function aD(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(Ut(t,e))return;n.uniformMatrix3fv(this.addr,!1,e),Bt(t,e)}else{if(Ut(t,i))return;x0.set(i),n.uniformMatrix3fv(this.addr,!1,x0),Bt(t,i)}}function cD(n,e){let t=this.cache,i=e.elements;if(i===void 0){if(Ut(t,e))return;n.uniformMatrix4fv(this.addr,!1,e),Bt(t,e)}else{if(Ut(t,i))return;_0.set(i),n.uniformMatrix4fv(this.addr,!1,_0),Bt(t,i)}}function lD(n,e){let t=this.cache;t[0]!==e&&(n.uniform1i(this.addr,e),t[0]=e)}function uD(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2i(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(Ut(t,e))return;n.uniform2iv(this.addr,e),Bt(t,e)}}function dD(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3i(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else{if(Ut(t,e))return;n.uniform3iv(this.addr,e),Bt(t,e)}}function fD(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4i(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(Ut(t,e))return;n.uniform4iv(this.addr,e),Bt(t,e)}}function hD(n,e){let t=this.cache;t[0]!==e&&(n.uniform1ui(this.addr,e),t[0]=e)}function pD(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y)&&(n.uniform2ui(this.addr,e.x,e.y),t[0]=e.x,t[1]=e.y);else{if(Ut(t,e))return;n.uniform2uiv(this.addr,e),Bt(t,e)}}function mD(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z)&&(n.uniform3ui(this.addr,e.x,e.y,e.z),t[0]=e.x,t[1]=e.y,t[2]=e.z);else{if(Ut(t,e))return;n.uniform3uiv(this.addr,e),Bt(t,e)}}function gD(n,e){let t=this.cache;if(e.x!==void 0)(t[0]!==e.x||t[1]!==e.y||t[2]!==e.z||t[3]!==e.w)&&(n.uniform4ui(this.addr,e.x,e.y,e.z,e.w),t[0]=e.x,t[1]=e.y,t[2]=e.z,t[3]=e.w);else{if(Ut(t,e))return;n.uniform4uiv(this.addr,e),Bt(t,e)}}function vD(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r);let o;this.type===n.SAMPLER_2D_SHADOW?(g0.compareFunction=Q0,o=g0):o=rx,t.setTexture2D(e||o,r)}function yD(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r),t.setTexture3D(e||sx,r)}function _D(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r),t.setTextureCube(e||ax,r)}function xD(n,e,t){let i=this.cache,r=t.allocateTextureUnit();i[0]!==r&&(n.uniform1i(this.addr,r),i[0]=r),t.setTexture2DArray(e||ox,r)}function ED(n){switch(n){case 5126:return nD;case 35664:return iD;case 35665:return rD;case 35666:return oD;case 35674:return sD;case 35675:return aD;case 35676:return cD;case 5124:case 35670:return lD;case 35667:case 35671:return uD;case 35668:case 35672:return dD;case 35669:case 35673:return fD;case 5125:return hD;case 36294:return pD;case 36295:return mD;case 36296:return gD;case 35678:case 36198:case 36298:case 36306:case 35682:return vD;case 35679:case 36299:case 36307:return yD;case 35680:case 36300:case 36308:case 36293:return _D;case 36289:case 36303:case 36311:case 36292:return xD}}function SD(n,e){n.uniform1fv(this.addr,e)}function bD(n,e){let t=as(e,this.size,2);n.uniform2fv(this.addr,t)}function MD(n,e){let t=as(e,this.size,3);n.uniform3fv(this.addr,t)}function wD(n,e){let t=as(e,this.size,4);n.uniform4fv(this.addr,t)}function TD(n,e){let t=as(e,this.size,4);n.uniformMatrix2fv(this.addr,!1,t)}function CD(n,e){let t=as(e,this.size,9);n.uniformMatrix3fv(this.addr,!1,t)}function ID(n,e){let t=as(e,this.size,16);n.uniformMatrix4fv(this.addr,!1,t)}function AD(n,e){n.uniform1iv(this.addr,e)}function DD(n,e){n.uniform2iv(this.addr,e)}function RD(n,e){n.uniform3iv(this.addr,e)}function ND(n,e){n.uniform4iv(this.addr,e)}function PD(n,e){n.uniform1uiv(this.addr,e)}function LD(n,e){n.uniform2uiv(this.addr,e)}function OD(n,e){n.uniform3uiv(this.addr,e)}function kD(n,e){n.uniform4uiv(this.addr,e)}function FD(n,e,t){let i=this.cache,r=e.length,o=eu(t,r);Ut(i,o)||(n.uniform1iv(this.addr,o),Bt(i,o));for(let s=0;s!==r;++s)t.setTexture2D(e[s]||rx,o[s])}function UD(n,e,t){let i=this.cache,r=e.length,o=eu(t,r);Ut(i,o)||(n.uniform1iv(this.addr,o),Bt(i,o));for(let s=0;s!==r;++s)t.setTexture3D(e[s]||sx,o[s])}function BD(n,e,t){let i=this.cache,r=e.length,o=eu(t,r);Ut(i,o)||(n.uniform1iv(this.addr,o),Bt(i,o));for(let s=0;s!==r;++s)t.setTextureCube(e[s]||ax,o[s])}function HD(n,e,t){let i=this.cache,r=e.length,o=eu(t,r);Ut(i,o)||(n.uniform1iv(this.addr,o),Bt(i,o));for(let s=0;s!==r;++s)t.setTexture2DArray(e[s]||ox,o[s])}function VD(n){switch(n){case 5126:return SD;case 35664:return bD;case 35665:return MD;case 35666:return wD;case 35674:return TD;case 35675:return CD;case 35676:return ID;case 5124:case 35670:return AD;case 35667:case 35671:return DD;case 35668:case 35672:return RD;case 35669:case 35673:return ND;case 5125:return PD;case 36294:return LD;case 36295:return OD;case 36296:return kD;case 35678:case 36198:case 36298:case 36306:case 35682:return FD;case 35679:case 36299:case 36307:return UD;case 35680:case 36300:case 36308:case 36293:return BD;case 36289:case 36303:case 36311:case 36292:return HD}}var Op=class{constructor(e,t,i){this.id=e,this.addr=i,this.cache=[],this.type=t.type,this.setValue=ED(t.type)}},kp=class{constructor(e,t,i){this.id=e,this.addr=i,this.cache=[],this.type=t.type,this.size=t.size,this.setValue=VD(t.type)}},Fp=class{constructor(e){this.id=e,this.seq=[],this.map={}}setValue(e,t,i){let r=this.seq;for(let o=0,s=r.length;o!==s;++o){let a=r[o];a.setValue(e,t[a.id],i)}}},Vh=/(\w+)(\])?(\[|\.)?/g;function S0(n,e){n.seq.push(e),n.map[e.id]=e}function zD(n,e,t){let i=n.name,r=i.length;for(Vh.lastIndex=0;;){let o=Vh.exec(i),s=Vh.lastIndex,a=o[1],c=o[2]==="]",l=o[3];if(c&&(a=a|0),l===void 0||l==="["&&s+2===r){S0(t,l===void 0?new Op(a,n,e):new kp(a,n,e));break}else{let f=t.map[a];f===void 0&&(f=new Fp(a),S0(t,f)),t=f}}}var Jo=class{constructor(e,t){this.seq=[],this.map={};let i=e.getProgramParameter(t,e.ACTIVE_UNIFORMS);for(let r=0;r<i;++r){let o=e.getActiveUniform(t,r),s=e.getUniformLocation(t,o.name);zD(o,s,this)}}setValue(e,t,i,r){let o=this.map[t];o!==void 0&&o.setValue(e,i,r)}setOptional(e,t,i){let r=t[i];r!==void 0&&this.setValue(e,i,r)}static upload(e,t,i,r){for(let o=0,s=t.length;o!==s;++o){let a=t[o],c=i[a.id];c.needsUpdate!==!1&&a.setValue(e,c.value,r)}}static seqWithValue(e,t){let i=[];for(let r=0,o=e.length;r!==o;++r){let s=e[r];s.id in t&&i.push(s)}return i}};function b0(n,e,t){let i=n.createShader(e);return n.shaderSource(i,t),n.compileShader(i),i}var GD=37297,jD=0;function WD(n,e){let t=n.split(`
`),i=[],r=Math.max(e-6,0),o=Math.min(e+6,t.length);for(let s=r;s<o;s++){let a=s+1;i.push(`${a===e?">":" "} ${a}: ${t[s]}`)}return i.join(`
`)}function $D(n){let e=lt.getPrimaries(lt.workingColorSpace),t=lt.getPrimaries(n),i;switch(e===t?i="":e===Dl&&t===Al?i="LinearDisplayP3ToLinearSRGB":e===Al&&t===Dl&&(i="LinearSRGBToLinearDisplayP3"),n){case ar:case Ql:return[i,"LinearTransferOETF"];case Tn:case fm:return[i,"sRGBTransferOETF"];default:return console.warn("THREE.WebGLProgram: Unsupported color space:",n),[i,"LinearTransferOETF"]}}function M0(n,e,t){let i=n.getShaderParameter(e,n.COMPILE_STATUS),r=n.getShaderInfoLog(e).trim();if(i&&r==="")return"";let o=/ERROR: 0:(\d+)/.exec(r);if(o){let s=parseInt(o[1]);return t.toUpperCase()+`

`+r+`

`+WD(n.getShaderSource(e),s)}else return r}function qD(n,e){let t=$D(e);return`vec4 ${n}( vec4 value ) { return ${t[0]}( ${t[1]}( value ) ); }`}function XD(n,e){let t;switch(e){case _T:t="Linear";break;case xT:t="Reinhard";break;case ET:t="Cineon";break;case om:t="ACESFilmic";break;case bT:t="AgX";break;case MT:t="Neutral";break;case ST:t="Custom";break;default:console.warn("THREE.WebGLProgram: Unsupported toneMapping:",e),t="Linear"}return"vec3 "+n+"( vec3 color ) { return "+t+"ToneMapping( color ); }"}var _l=new k;function YD(){lt.getLuminanceCoefficients(_l);let n=_l.x.toFixed(4),e=_l.y.toFixed(4),t=_l.z.toFixed(4);return["float luminance( const in vec3 rgb ) {",`	const vec3 weights = vec3( ${n}, ${e}, ${t} );`,"	return dot( weights, rgb );","}"].join(`
`)}function ZD(n){return[n.extensionClipCullDistance?"#extension GL_ANGLE_clip_cull_distance : require":"",n.extensionMultiDraw?"#extension GL_ANGLE_multi_draw : require":""].filter(ta).join(`
`)}function KD(n){let e=[];for(let t in n){let i=n[t];i!==!1&&e.push("#define "+t+" "+i)}return e.join(`
`)}function JD(n,e){let t={},i=n.getProgramParameter(e,n.ACTIVE_ATTRIBUTES);for(let r=0;r<i;r++){let o=n.getActiveAttrib(e,r),s=o.name,a=1;o.type===n.FLOAT_MAT2&&(a=2),o.type===n.FLOAT_MAT3&&(a=3),o.type===n.FLOAT_MAT4&&(a=4),t[s]={type:o.type,location:n.getAttribLocation(e,s),locationSize:a}}return t}function ta(n){return n!==""}function w0(n,e){let t=e.numSpotLightShadows+e.numSpotLightMaps-e.numSpotLightShadowsWithMaps;return n.replace(/NUM_DIR_LIGHTS/g,e.numDirLights).replace(/NUM_SPOT_LIGHTS/g,e.numSpotLights).replace(/NUM_SPOT_LIGHT_MAPS/g,e.numSpotLightMaps).replace(/NUM_SPOT_LIGHT_COORDS/g,t).replace(/NUM_RECT_AREA_LIGHTS/g,e.numRectAreaLights).replace(/NUM_POINT_LIGHTS/g,e.numPointLights).replace(/NUM_HEMI_LIGHTS/g,e.numHemiLights).replace(/NUM_DIR_LIGHT_SHADOWS/g,e.numDirLightShadows).replace(/NUM_SPOT_LIGHT_SHADOWS_WITH_MAPS/g,e.numSpotLightShadowsWithMaps).replace(/NUM_SPOT_LIGHT_SHADOWS/g,e.numSpotLightShadows).replace(/NUM_POINT_LIGHT_SHADOWS/g,e.numPointLightShadows)}function T0(n,e){return n.replace(/NUM_CLIPPING_PLANES/g,e.numClippingPlanes).replace(/UNION_CLIPPING_PLANES/g,e.numClippingPlanes-e.numClipIntersection)}var QD=/^[ \t]*#include +<([\w\d./]+)>/gm;function Up(n){return n.replace(QD,t1)}var e1=new Map;function t1(n,e){let t=ze[e];if(t===void 0){let i=e1.get(e);if(i!==void 0)t=ze[i],console.warn('THREE.WebGLRenderer: Shader chunk "%s" has been deprecated. Use "%s" instead.',e,i);else throw new Error("Can not resolve #include <"+e+">")}return Up(t)}var n1=/#pragma unroll_loop_start\s+for\s*\(\s*int\s+i\s*=\s*(\d+)\s*;\s*i\s*<\s*(\d+)\s*;\s*i\s*\+\+\s*\)\s*{([\s\S]+?)}\s+#pragma unroll_loop_end/g;function C0(n){return n.replace(n1,i1)}function i1(n,e,t,i){let r="";for(let o=parseInt(e);o<parseInt(t);o++)r+=i.replace(/\[\s*i\s*\]/g,"[ "+o+" ]").replace(/UNROLLED_LOOP_INDEX/g,o);return r}function I0(n){let e=`precision ${n.precision} float;
	precision ${n.precision} int;
	precision ${n.precision} sampler2D;
	precision ${n.precision} samplerCube;
	precision ${n.precision} sampler3D;
	precision ${n.precision} sampler2DArray;
	precision ${n.precision} sampler2DShadow;
	precision ${n.precision} samplerCubeShadow;
	precision ${n.precision} sampler2DArrayShadow;
	precision ${n.precision} isampler2D;
	precision ${n.precision} isampler3D;
	precision ${n.precision} isamplerCube;
	precision ${n.precision} isampler2DArray;
	precision ${n.precision} usampler2D;
	precision ${n.precision} usampler3D;
	precision ${n.precision} usamplerCube;
	precision ${n.precision} usampler2DArray;
	`;return n.precision==="highp"?e+=`
#define HIGH_PRECISION`:n.precision==="mediump"?e+=`
#define MEDIUM_PRECISION`:n.precision==="lowp"&&(e+=`
#define LOW_PRECISION`),e}function r1(n){let e="SHADOWMAP_TYPE_BASIC";return n.shadowMapType===B0?e="SHADOWMAP_TYPE_PCF":n.shadowMapType===Jw?e="SHADOWMAP_TYPE_PCF_SOFT":n.shadowMapType===Ni&&(e="SHADOWMAP_TYPE_VSM"),e}function o1(n){let e="ENVMAP_TYPE_CUBE";if(n.envMap)switch(n.envMapMode){case es:case ts:e="ENVMAP_TYPE_CUBE";break;case Jl:e="ENVMAP_TYPE_CUBE_UV";break}return e}function s1(n){let e="ENVMAP_MODE_REFLECTION";return n.envMap&&n.envMapMode===ts&&(e="ENVMAP_MODE_REFRACTION"),e}function a1(n){let e="ENVMAP_BLENDING_NONE";if(n.envMap)switch(n.combine){case H0:e="ENVMAP_BLENDING_MULTIPLY";break;case vT:e="ENVMAP_BLENDING_MIX";break;case yT:e="ENVMAP_BLENDING_ADD";break}return e}function c1(n){let e=n.envMapCubeUVHeight;if(e===null)return null;let t=Math.log2(e)-2,i=1/e;return{texelWidth:1/(3*Math.max(Math.pow(2,t),112)),texelHeight:i,maxMip:t}}function l1(n,e,t,i){let r=n.getContext(),o=t.defines,s=t.vertexShader,a=t.fragmentShader,c=r1(t),l=o1(t),u=s1(t),f=a1(t),h=c1(t),p=ZD(t),v=KD(o),E=r.createProgram(),m,g,C=t.glslVersion?"#version "+t.glslVersion+`
`:"";t.isRawShaderMaterial?(m=["#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,v].filter(ta).join(`
`),m.length>0&&(m+=`
`),g=["#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,v].filter(ta).join(`
`),g.length>0&&(g+=`
`)):(m=[I0(t),"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,v,t.extensionClipCullDistance?"#define USE_CLIP_DISTANCE":"",t.batching?"#define USE_BATCHING":"",t.batchingColor?"#define USE_BATCHING_COLOR":"",t.instancing?"#define USE_INSTANCING":"",t.instancingColor?"#define USE_INSTANCING_COLOR":"",t.instancingMorph?"#define USE_INSTANCING_MORPH":"",t.useFog&&t.fog?"#define USE_FOG":"",t.useFog&&t.fogExp2?"#define FOG_EXP2":"",t.map?"#define USE_MAP":"",t.envMap?"#define USE_ENVMAP":"",t.envMap?"#define "+u:"",t.lightMap?"#define USE_LIGHTMAP":"",t.aoMap?"#define USE_AOMAP":"",t.bumpMap?"#define USE_BUMPMAP":"",t.normalMap?"#define USE_NORMALMAP":"",t.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",t.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",t.displacementMap?"#define USE_DISPLACEMENTMAP":"",t.emissiveMap?"#define USE_EMISSIVEMAP":"",t.anisotropy?"#define USE_ANISOTROPY":"",t.anisotropyMap?"#define USE_ANISOTROPYMAP":"",t.clearcoatMap?"#define USE_CLEARCOATMAP":"",t.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",t.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",t.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",t.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",t.specularMap?"#define USE_SPECULARMAP":"",t.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",t.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",t.roughnessMap?"#define USE_ROUGHNESSMAP":"",t.metalnessMap?"#define USE_METALNESSMAP":"",t.alphaMap?"#define USE_ALPHAMAP":"",t.alphaHash?"#define USE_ALPHAHASH":"",t.transmission?"#define USE_TRANSMISSION":"",t.transmissionMap?"#define USE_TRANSMISSIONMAP":"",t.thicknessMap?"#define USE_THICKNESSMAP":"",t.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",t.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",t.mapUv?"#define MAP_UV "+t.mapUv:"",t.alphaMapUv?"#define ALPHAMAP_UV "+t.alphaMapUv:"",t.lightMapUv?"#define LIGHTMAP_UV "+t.lightMapUv:"",t.aoMapUv?"#define AOMAP_UV "+t.aoMapUv:"",t.emissiveMapUv?"#define EMISSIVEMAP_UV "+t.emissiveMapUv:"",t.bumpMapUv?"#define BUMPMAP_UV "+t.bumpMapUv:"",t.normalMapUv?"#define NORMALMAP_UV "+t.normalMapUv:"",t.displacementMapUv?"#define DISPLACEMENTMAP_UV "+t.displacementMapUv:"",t.metalnessMapUv?"#define METALNESSMAP_UV "+t.metalnessMapUv:"",t.roughnessMapUv?"#define ROUGHNESSMAP_UV "+t.roughnessMapUv:"",t.anisotropyMapUv?"#define ANISOTROPYMAP_UV "+t.anisotropyMapUv:"",t.clearcoatMapUv?"#define CLEARCOATMAP_UV "+t.clearcoatMapUv:"",t.clearcoatNormalMapUv?"#define CLEARCOAT_NORMALMAP_UV "+t.clearcoatNormalMapUv:"",t.clearcoatRoughnessMapUv?"#define CLEARCOAT_ROUGHNESSMAP_UV "+t.clearcoatRoughnessMapUv:"",t.iridescenceMapUv?"#define IRIDESCENCEMAP_UV "+t.iridescenceMapUv:"",t.iridescenceThicknessMapUv?"#define IRIDESCENCE_THICKNESSMAP_UV "+t.iridescenceThicknessMapUv:"",t.sheenColorMapUv?"#define SHEEN_COLORMAP_UV "+t.sheenColorMapUv:"",t.sheenRoughnessMapUv?"#define SHEEN_ROUGHNESSMAP_UV "+t.sheenRoughnessMapUv:"",t.specularMapUv?"#define SPECULARMAP_UV "+t.specularMapUv:"",t.specularColorMapUv?"#define SPECULAR_COLORMAP_UV "+t.specularColorMapUv:"",t.specularIntensityMapUv?"#define SPECULAR_INTENSITYMAP_UV "+t.specularIntensityMapUv:"",t.transmissionMapUv?"#define TRANSMISSIONMAP_UV "+t.transmissionMapUv:"",t.thicknessMapUv?"#define THICKNESSMAP_UV "+t.thicknessMapUv:"",t.vertexTangents&&t.flatShading===!1?"#define USE_TANGENT":"",t.vertexColors?"#define USE_COLOR":"",t.vertexAlphas?"#define USE_COLOR_ALPHA":"",t.vertexUv1s?"#define USE_UV1":"",t.vertexUv2s?"#define USE_UV2":"",t.vertexUv3s?"#define USE_UV3":"",t.pointsUvs?"#define USE_POINTS_UV":"",t.flatShading?"#define FLAT_SHADED":"",t.skinning?"#define USE_SKINNING":"",t.morphTargets?"#define USE_MORPHTARGETS":"",t.morphNormals&&t.flatShading===!1?"#define USE_MORPHNORMALS":"",t.morphColors?"#define USE_MORPHCOLORS":"",t.morphTargetsCount>0?"#define MORPHTARGETS_TEXTURE_STRIDE "+t.morphTextureStride:"",t.morphTargetsCount>0?"#define MORPHTARGETS_COUNT "+t.morphTargetsCount:"",t.doubleSided?"#define DOUBLE_SIDED":"",t.flipSided?"#define FLIP_SIDED":"",t.shadowMapEnabled?"#define USE_SHADOWMAP":"",t.shadowMapEnabled?"#define "+c:"",t.sizeAttenuation?"#define USE_SIZEATTENUATION":"",t.numLightProbes>0?"#define USE_LIGHT_PROBES":"",t.logarithmicDepthBuffer?"#define USE_LOGDEPTHBUF":"",t.reverseDepthBuffer?"#define USE_REVERSEDEPTHBUF":"","uniform mat4 modelMatrix;","uniform mat4 modelViewMatrix;","uniform mat4 projectionMatrix;","uniform mat4 viewMatrix;","uniform mat3 normalMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;","#ifdef USE_INSTANCING","	attribute mat4 instanceMatrix;","#endif","#ifdef USE_INSTANCING_COLOR","	attribute vec3 instanceColor;","#endif","#ifdef USE_INSTANCING_MORPH","	uniform sampler2D morphTexture;","#endif","attribute vec3 position;","attribute vec3 normal;","attribute vec2 uv;","#ifdef USE_UV1","	attribute vec2 uv1;","#endif","#ifdef USE_UV2","	attribute vec2 uv2;","#endif","#ifdef USE_UV3","	attribute vec2 uv3;","#endif","#ifdef USE_TANGENT","	attribute vec4 tangent;","#endif","#if defined( USE_COLOR_ALPHA )","	attribute vec4 color;","#elif defined( USE_COLOR )","	attribute vec3 color;","#endif","#ifdef USE_SKINNING","	attribute vec4 skinIndex;","	attribute vec4 skinWeight;","#endif",`
`].filter(ta).join(`
`),g=[I0(t),"#define SHADER_TYPE "+t.shaderType,"#define SHADER_NAME "+t.shaderName,v,t.useFog&&t.fog?"#define USE_FOG":"",t.useFog&&t.fogExp2?"#define FOG_EXP2":"",t.alphaToCoverage?"#define ALPHA_TO_COVERAGE":"",t.map?"#define USE_MAP":"",t.matcap?"#define USE_MATCAP":"",t.envMap?"#define USE_ENVMAP":"",t.envMap?"#define "+l:"",t.envMap?"#define "+u:"",t.envMap?"#define "+f:"",h?"#define CUBEUV_TEXEL_WIDTH "+h.texelWidth:"",h?"#define CUBEUV_TEXEL_HEIGHT "+h.texelHeight:"",h?"#define CUBEUV_MAX_MIP "+h.maxMip+".0":"",t.lightMap?"#define USE_LIGHTMAP":"",t.aoMap?"#define USE_AOMAP":"",t.bumpMap?"#define USE_BUMPMAP":"",t.normalMap?"#define USE_NORMALMAP":"",t.normalMapObjectSpace?"#define USE_NORMALMAP_OBJECTSPACE":"",t.normalMapTangentSpace?"#define USE_NORMALMAP_TANGENTSPACE":"",t.emissiveMap?"#define USE_EMISSIVEMAP":"",t.anisotropy?"#define USE_ANISOTROPY":"",t.anisotropyMap?"#define USE_ANISOTROPYMAP":"",t.clearcoat?"#define USE_CLEARCOAT":"",t.clearcoatMap?"#define USE_CLEARCOATMAP":"",t.clearcoatRoughnessMap?"#define USE_CLEARCOAT_ROUGHNESSMAP":"",t.clearcoatNormalMap?"#define USE_CLEARCOAT_NORMALMAP":"",t.dispersion?"#define USE_DISPERSION":"",t.iridescence?"#define USE_IRIDESCENCE":"",t.iridescenceMap?"#define USE_IRIDESCENCEMAP":"",t.iridescenceThicknessMap?"#define USE_IRIDESCENCE_THICKNESSMAP":"",t.specularMap?"#define USE_SPECULARMAP":"",t.specularColorMap?"#define USE_SPECULAR_COLORMAP":"",t.specularIntensityMap?"#define USE_SPECULAR_INTENSITYMAP":"",t.roughnessMap?"#define USE_ROUGHNESSMAP":"",t.metalnessMap?"#define USE_METALNESSMAP":"",t.alphaMap?"#define USE_ALPHAMAP":"",t.alphaTest?"#define USE_ALPHATEST":"",t.alphaHash?"#define USE_ALPHAHASH":"",t.sheen?"#define USE_SHEEN":"",t.sheenColorMap?"#define USE_SHEEN_COLORMAP":"",t.sheenRoughnessMap?"#define USE_SHEEN_ROUGHNESSMAP":"",t.transmission?"#define USE_TRANSMISSION":"",t.transmissionMap?"#define USE_TRANSMISSIONMAP":"",t.thicknessMap?"#define USE_THICKNESSMAP":"",t.vertexTangents&&t.flatShading===!1?"#define USE_TANGENT":"",t.vertexColors||t.instancingColor||t.batchingColor?"#define USE_COLOR":"",t.vertexAlphas?"#define USE_COLOR_ALPHA":"",t.vertexUv1s?"#define USE_UV1":"",t.vertexUv2s?"#define USE_UV2":"",t.vertexUv3s?"#define USE_UV3":"",t.pointsUvs?"#define USE_POINTS_UV":"",t.gradientMap?"#define USE_GRADIENTMAP":"",t.flatShading?"#define FLAT_SHADED":"",t.doubleSided?"#define DOUBLE_SIDED":"",t.flipSided?"#define FLIP_SIDED":"",t.shadowMapEnabled?"#define USE_SHADOWMAP":"",t.shadowMapEnabled?"#define "+c:"",t.premultipliedAlpha?"#define PREMULTIPLIED_ALPHA":"",t.numLightProbes>0?"#define USE_LIGHT_PROBES":"",t.decodeVideoTexture?"#define DECODE_VIDEO_TEXTURE":"",t.logarithmicDepthBuffer?"#define USE_LOGDEPTHBUF":"",t.reverseDepthBuffer?"#define USE_REVERSEDEPTHBUF":"","uniform mat4 viewMatrix;","uniform vec3 cameraPosition;","uniform bool isOrthographic;",t.toneMapping!==ir?"#define TONE_MAPPING":"",t.toneMapping!==ir?ze.tonemapping_pars_fragment:"",t.toneMapping!==ir?XD("toneMapping",t.toneMapping):"",t.dithering?"#define DITHERING":"",t.opaque?"#define OPAQUE":"",ze.colorspace_pars_fragment,qD("linearToOutputTexel",t.outputColorSpace),YD(),t.useDepthPacking?"#define DEPTH_PACKING "+t.depthPacking:"",`
`].filter(ta).join(`
`)),s=Up(s),s=w0(s,t),s=T0(s,t),a=Up(a),a=w0(a,t),a=T0(a,t),s=C0(s),a=C0(a),t.isRawShaderMaterial!==!0&&(C=`#version 300 es
`,m=[p,"#define attribute in","#define varying out","#define texture2D texture"].join(`
`)+`
`+m,g=["#define varying in",t.glslVersion===$_?"":"layout(location = 0) out highp vec4 pc_fragColor;",t.glslVersion===$_?"":"#define gl_FragColor pc_fragColor","#define gl_FragDepthEXT gl_FragDepth","#define texture2D texture","#define textureCube texture","#define texture2DProj textureProj","#define texture2DLodEXT textureLod","#define texture2DProjLodEXT textureProjLod","#define textureCubeLodEXT textureLod","#define texture2DGradEXT textureGrad","#define texture2DProjGradEXT textureProjGrad","#define textureCubeGradEXT textureGrad"].join(`
`)+`
`+g);let M=C+m+s,I=C+g+a,B=b0(r,r.VERTEX_SHADER,M),N=b0(r,r.FRAGMENT_SHADER,I);r.attachShader(E,B),r.attachShader(E,N),t.index0AttributeName!==void 0?r.bindAttribLocation(E,0,t.index0AttributeName):t.morphTargets===!0&&r.bindAttribLocation(E,0,"position"),r.linkProgram(E);function A(S){if(n.debug.checkShaderErrors){let W=r.getProgramInfoLog(E).trim(),z=r.getShaderInfoLog(B).trim(),$=r.getShaderInfoLog(N).trim(),ee=!0,V=!0;if(r.getProgramParameter(E,r.LINK_STATUS)===!1)if(ee=!1,typeof n.debug.onShaderError=="function")n.debug.onShaderError(r,E,B,N);else{let ie=M0(r,B,"vertex"),j=M0(r,N,"fragment");console.error("THREE.WebGLProgram: Shader Error "+r.getError()+" - VALIDATE_STATUS "+r.getProgramParameter(E,r.VALIDATE_STATUS)+`

Material Name: `+S.name+`
Material Type: `+S.type+`

Program Info Log: `+W+`
`+ie+`
`+j)}else W!==""?console.warn("THREE.WebGLProgram: Program Info Log:",W):(z===""||$==="")&&(V=!1);V&&(S.diagnostics={runnable:ee,programLog:W,vertexShader:{log:z,prefix:m},fragmentShader:{log:$,prefix:g}})}r.deleteShader(B),r.deleteShader(N),H=new Jo(r,E),se=JD(r,E)}let H;this.getUniforms=function(){return H===void 0&&A(this),H};let se;this.getAttributes=function(){return se===void 0&&A(this),se};let y=t.rendererExtensionParallelShaderCompile===!1;return this.isReady=function(){return y===!1&&(y=r.getProgramParameter(E,GD)),y},this.destroy=function(){i.releaseStatesOfProgram(this),r.deleteProgram(E),this.program=void 0},this.type=t.shaderType,this.name=t.shaderName,this.id=jD++,this.cacheKey=e,this.usedTimes=1,this.program=E,this.vertexShader=B,this.fragmentShader=N,this}var u1=0,Bp=class{constructor(){this.shaderCache=new Map,this.materialCache=new Map}update(e){let t=e.vertexShader,i=e.fragmentShader,r=this._getShaderStage(t),o=this._getShaderStage(i),s=this._getShaderCacheForMaterial(e);return s.has(r)===!1&&(s.add(r),r.usedTimes++),s.has(o)===!1&&(s.add(o),o.usedTimes++),this}remove(e){let t=this.materialCache.get(e);for(let i of t)i.usedTimes--,i.usedTimes===0&&this.shaderCache.delete(i.code);return this.materialCache.delete(e),this}getVertexShaderID(e){return this._getShaderStage(e.vertexShader).id}getFragmentShaderID(e){return this._getShaderStage(e.fragmentShader).id}dispose(){this.shaderCache.clear(),this.materialCache.clear()}_getShaderCacheForMaterial(e){let t=this.materialCache,i=t.get(e);return i===void 0&&(i=new Set,t.set(e,i)),i}_getShaderStage(e){let t=this.shaderCache,i=t.get(e);return i===void 0&&(i=new Hp(e),t.set(e,i)),i}},Hp=class{constructor(e){this.id=u1++,this.code=e,this.usedTimes=0}};function d1(n,e,t,i,r,o,s){let a=new sa,c=new Bp,l=new Set,u=[],f=r.logarithmicDepthBuffer,h=r.reverseDepthBuffer,p=r.vertexTextures,v=r.precision,E={MeshDepthMaterial:"depth",MeshDistanceMaterial:"distanceRGBA",MeshNormalMaterial:"normal",MeshBasicMaterial:"basic",MeshLambertMaterial:"lambert",MeshPhongMaterial:"phong",MeshToonMaterial:"toon",MeshStandardMaterial:"physical",MeshPhysicalMaterial:"physical",MeshMatcapMaterial:"matcap",LineBasicMaterial:"basic",LineDashedMaterial:"dashed",PointsMaterial:"points",ShadowMaterial:"shadow",SpriteMaterial:"sprite"};function m(y){return l.add(y),y===0?"uv":`uv${y}`}function g(y,S,W,z,$){let ee=z.fog,V=$.geometry,ie=y.isMeshStandardMaterial?z.environment:null,j=(y.isMeshStandardMaterial?t:e).get(y.envMap||ie),pe=j&&j.mapping===Jl?j.image.height:null,me=E[y.type];y.precision!==null&&(v=r.getMaxPrecision(y.precision),v!==y.precision&&console.warn("THREE.WebGLProgram.getParameters:",y.precision,"not supported, using",v,"instead."));let be=V.morphAttributes.position||V.morphAttributes.normal||V.morphAttributes.color,it=be!==void 0?be.length:0,ut=0;V.morphAttributes.position!==void 0&&(ut=1),V.morphAttributes.normal!==void 0&&(ut=2),V.morphAttributes.color!==void 0&&(ut=3);let q,te,Ee,ge;if(me){let on=ci[me];q=on.vertexShader,te=on.fragmentShader}else q=y.vertexShader,te=y.fragmentShader,c.update(y),Ee=c.getVertexShaderID(y),ge=c.getFragmentShaderID(y);let He=n.getRenderTarget(),Pe=$.isInstancedMesh===!0,Ye=$.isBatchedMesh===!0,pt=!!y.map,Ze=!!y.matcap,D=!!j,gn=!!y.aoMap,qe=!!y.lightMap,et=!!y.bumpMap,Oe=!!y.normalMap,xt=!!y.displacementMap,Ue=!!y.emissiveMap,T=!!y.metalnessMap,_=!!y.roughnessMap,O=y.anisotropy>0,Y=y.clearcoat>0,J=y.dispersion>0,X=y.iridescence>0,Me=y.sheen>0,le=y.transmission>0,ve=O&&!!y.anisotropyMap,tt=Y&&!!y.clearcoatMap,ne=Y&&!!y.clearcoatNormalMap,ye=Y&&!!y.clearcoatRoughnessMap,ke=X&&!!y.iridescenceMap,Fe=X&&!!y.iridescenceThicknessMap,_e=Me&&!!y.sheenColorMap,Xe=Me&&!!y.sheenRoughnessMap,Ve=!!y.specularMap,_t=!!y.specularColorMap,R=!!y.specularIntensityMap,fe=le&&!!y.transmissionMap,G=le&&!!y.thicknessMap,K=!!y.gradientMap,ue=!!y.alphaMap,he=y.alphaTest>0,Ke=!!y.alphaHash,Lt=!!y.extensions,rn=ir;y.toneMapped&&(He===null||He.isXRRenderTarget===!0)&&(rn=n.toneMapping);let rt={shaderID:me,shaderType:y.type,shaderName:y.name,vertexShader:q,fragmentShader:te,defines:y.defines,customVertexShaderID:Ee,customFragmentShaderID:ge,isRawShaderMaterial:y.isRawShaderMaterial===!0,glslVersion:y.glslVersion,precision:v,batching:Ye,batchingColor:Ye&&$._colorsTexture!==null,instancing:Pe,instancingColor:Pe&&$.instanceColor!==null,instancingMorph:Pe&&$.morphTexture!==null,supportsVertexTextures:p,outputColorSpace:He===null?n.outputColorSpace:He.isXRRenderTarget===!0?He.texture.colorSpace:ar,alphaToCoverage:!!y.alphaToCoverage,map:pt,matcap:Ze,envMap:D,envMapMode:D&&j.mapping,envMapCubeUVHeight:pe,aoMap:gn,lightMap:qe,bumpMap:et,normalMap:Oe,displacementMap:p&&xt,emissiveMap:Ue,normalMapObjectSpace:Oe&&y.normalMapType===IT,normalMapTangentSpace:Oe&&y.normalMapType===J0,metalnessMap:T,roughnessMap:_,anisotropy:O,anisotropyMap:ve,clearcoat:Y,clearcoatMap:tt,clearcoatNormalMap:ne,clearcoatRoughnessMap:ye,dispersion:J,iridescence:X,iridescenceMap:ke,iridescenceThicknessMap:Fe,sheen:Me,sheenColorMap:_e,sheenRoughnessMap:Xe,specularMap:Ve,specularColorMap:_t,specularIntensityMap:R,transmission:le,transmissionMap:fe,thicknessMap:G,gradientMap:K,opaque:y.transparent===!1&&y.blending===Yo&&y.alphaToCoverage===!1,alphaMap:ue,alphaTest:he,alphaHash:Ke,combine:y.combine,mapUv:pt&&m(y.map.channel),aoMapUv:gn&&m(y.aoMap.channel),lightMapUv:qe&&m(y.lightMap.channel),bumpMapUv:et&&m(y.bumpMap.channel),normalMapUv:Oe&&m(y.normalMap.channel),displacementMapUv:xt&&m(y.displacementMap.channel),emissiveMapUv:Ue&&m(y.emissiveMap.channel),metalnessMapUv:T&&m(y.metalnessMap.channel),roughnessMapUv:_&&m(y.roughnessMap.channel),anisotropyMapUv:ve&&m(y.anisotropyMap.channel),clearcoatMapUv:tt&&m(y.clearcoatMap.channel),clearcoatNormalMapUv:ne&&m(y.clearcoatNormalMap.channel),clearcoatRoughnessMapUv:ye&&m(y.clearcoatRoughnessMap.channel),iridescenceMapUv:ke&&m(y.iridescenceMap.channel),iridescenceThicknessMapUv:Fe&&m(y.iridescenceThicknessMap.channel),sheenColorMapUv:_e&&m(y.sheenColorMap.channel),sheenRoughnessMapUv:Xe&&m(y.sheenRoughnessMap.channel),specularMapUv:Ve&&m(y.specularMap.channel),specularColorMapUv:_t&&m(y.specularColorMap.channel),specularIntensityMapUv:R&&m(y.specularIntensityMap.channel),transmissionMapUv:fe&&m(y.transmissionMap.channel),thicknessMapUv:G&&m(y.thicknessMap.channel),alphaMapUv:ue&&m(y.alphaMap.channel),vertexTangents:!!V.attributes.tangent&&(Oe||O),vertexColors:y.vertexColors,vertexAlphas:y.vertexColors===!0&&!!V.attributes.color&&V.attributes.color.itemSize===4,pointsUvs:$.isPoints===!0&&!!V.attributes.uv&&(pt||ue),fog:!!ee,useFog:y.fog===!0,fogExp2:!!ee&&ee.isFogExp2,flatShading:y.flatShading===!0,sizeAttenuation:y.sizeAttenuation===!0,logarithmicDepthBuffer:f,reverseDepthBuffer:h,skinning:$.isSkinnedMesh===!0,morphTargets:V.morphAttributes.position!==void 0,morphNormals:V.morphAttributes.normal!==void 0,morphColors:V.morphAttributes.color!==void 0,morphTargetsCount:it,morphTextureStride:ut,numDirLights:S.directional.length,numPointLights:S.point.length,numSpotLights:S.spot.length,numSpotLightMaps:S.spotLightMap.length,numRectAreaLights:S.rectArea.length,numHemiLights:S.hemi.length,numDirLightShadows:S.directionalShadowMap.length,numPointLightShadows:S.pointShadowMap.length,numSpotLightShadows:S.spotShadowMap.length,numSpotLightShadowsWithMaps:S.numSpotLightShadowsWithMaps,numLightProbes:S.numLightProbes,numClippingPlanes:s.numPlanes,numClipIntersection:s.numIntersection,dithering:y.dithering,shadowMapEnabled:n.shadowMap.enabled&&W.length>0,shadowMapType:n.shadowMap.type,toneMapping:rn,decodeVideoTexture:pt&&y.map.isVideoTexture===!0&&lt.getTransfer(y.map.colorSpace)===St,premultipliedAlpha:y.premultipliedAlpha,doubleSided:y.side===Yn,flipSided:y.side===fn,useDepthPacking:y.depthPacking>=0,depthPacking:y.depthPacking||0,index0AttributeName:y.index0AttributeName,extensionClipCullDistance:Lt&&y.extensions.clipCullDistance===!0&&i.has("WEBGL_clip_cull_distance"),extensionMultiDraw:(Lt&&y.extensions.multiDraw===!0||Ye)&&i.has("WEBGL_multi_draw"),rendererExtensionParallelShaderCompile:i.has("KHR_parallel_shader_compile"),customProgramCacheKey:y.customProgramCacheKey()};return rt.vertexUv1s=l.has(1),rt.vertexUv2s=l.has(2),rt.vertexUv3s=l.has(3),l.clear(),rt}function C(y){let S=[];if(y.shaderID?S.push(y.shaderID):(S.push(y.customVertexShaderID),S.push(y.customFragmentShaderID)),y.defines!==void 0)for(let W in y.defines)S.push(W),S.push(y.defines[W]);return y.isRawShaderMaterial===!1&&(M(S,y),I(S,y),S.push(n.outputColorSpace)),S.push(y.customProgramCacheKey),S.join()}function M(y,S){y.push(S.precision),y.push(S.outputColorSpace),y.push(S.envMapMode),y.push(S.envMapCubeUVHeight),y.push(S.mapUv),y.push(S.alphaMapUv),y.push(S.lightMapUv),y.push(S.aoMapUv),y.push(S.bumpMapUv),y.push(S.normalMapUv),y.push(S.displacementMapUv),y.push(S.emissiveMapUv),y.push(S.metalnessMapUv),y.push(S.roughnessMapUv),y.push(S.anisotropyMapUv),y.push(S.clearcoatMapUv),y.push(S.clearcoatNormalMapUv),y.push(S.clearcoatRoughnessMapUv),y.push(S.iridescenceMapUv),y.push(S.iridescenceThicknessMapUv),y.push(S.sheenColorMapUv),y.push(S.sheenRoughnessMapUv),y.push(S.specularMapUv),y.push(S.specularColorMapUv),y.push(S.specularIntensityMapUv),y.push(S.transmissionMapUv),y.push(S.thicknessMapUv),y.push(S.combine),y.push(S.fogExp2),y.push(S.sizeAttenuation),y.push(S.morphTargetsCount),y.push(S.morphAttributeCount),y.push(S.numDirLights),y.push(S.numPointLights),y.push(S.numSpotLights),y.push(S.numSpotLightMaps),y.push(S.numHemiLights),y.push(S.numRectAreaLights),y.push(S.numDirLightShadows),y.push(S.numPointLightShadows),y.push(S.numSpotLightShadows),y.push(S.numSpotLightShadowsWithMaps),y.push(S.numLightProbes),y.push(S.shadowMapType),y.push(S.toneMapping),y.push(S.numClippingPlanes),y.push(S.numClipIntersection),y.push(S.depthPacking)}function I(y,S){a.disableAll(),S.supportsVertexTextures&&a.enable(0),S.instancing&&a.enable(1),S.instancingColor&&a.enable(2),S.instancingMorph&&a.enable(3),S.matcap&&a.enable(4),S.envMap&&a.enable(5),S.normalMapObjectSpace&&a.enable(6),S.normalMapTangentSpace&&a.enable(7),S.clearcoat&&a.enable(8),S.iridescence&&a.enable(9),S.alphaTest&&a.enable(10),S.vertexColors&&a.enable(11),S.vertexAlphas&&a.enable(12),S.vertexUv1s&&a.enable(13),S.vertexUv2s&&a.enable(14),S.vertexUv3s&&a.enable(15),S.vertexTangents&&a.enable(16),S.anisotropy&&a.enable(17),S.alphaHash&&a.enable(18),S.batching&&a.enable(19),S.dispersion&&a.enable(20),S.batchingColor&&a.enable(21),y.push(a.mask),a.disableAll(),S.fog&&a.enable(0),S.useFog&&a.enable(1),S.flatShading&&a.enable(2),S.logarithmicDepthBuffer&&a.enable(3),S.reverseDepthBuffer&&a.enable(4),S.skinning&&a.enable(5),S.morphTargets&&a.enable(6),S.morphNormals&&a.enable(7),S.morphColors&&a.enable(8),S.premultipliedAlpha&&a.enable(9),S.shadowMapEnabled&&a.enable(10),S.doubleSided&&a.enable(11),S.flipSided&&a.enable(12),S.useDepthPacking&&a.enable(13),S.dithering&&a.enable(14),S.transmission&&a.enable(15),S.sheen&&a.enable(16),S.opaque&&a.enable(17),S.pointsUvs&&a.enable(18),S.decodeVideoTexture&&a.enable(19),S.alphaToCoverage&&a.enable(20),y.push(a.mask)}function B(y){let S=E[y.type],W;if(S){let z=ci[S];W=tC.clone(z.uniforms)}else W=y.uniforms;return W}function N(y,S){let W;for(let z=0,$=u.length;z<$;z++){let ee=u[z];if(ee.cacheKey===S){W=ee,++W.usedTimes;break}}return W===void 0&&(W=new l1(n,S,y,o),u.push(W)),W}function A(y){if(--y.usedTimes===0){let S=u.indexOf(y);u[S]=u[u.length-1],u.pop(),y.destroy()}}function H(y){c.remove(y)}function se(){c.dispose()}return{getParameters:g,getProgramCacheKey:C,getUniforms:B,acquireProgram:N,releaseProgram:A,releaseShaderCache:H,programs:u,dispose:se}}function f1(){let n=new WeakMap;function e(s){return n.has(s)}function t(s){let a=n.get(s);return a===void 0&&(a={},n.set(s,a)),a}function i(s){n.delete(s)}function r(s,a,c){n.get(s)[a]=c}function o(){n=new WeakMap}return{has:e,get:t,remove:i,update:r,dispose:o}}function h1(n,e){return n.groupOrder!==e.groupOrder?n.groupOrder-e.groupOrder:n.renderOrder!==e.renderOrder?n.renderOrder-e.renderOrder:n.material.id!==e.material.id?n.material.id-e.material.id:n.z!==e.z?n.z-e.z:n.id-e.id}function A0(n,e){return n.groupOrder!==e.groupOrder?n.groupOrder-e.groupOrder:n.renderOrder!==e.renderOrder?n.renderOrder-e.renderOrder:n.z!==e.z?e.z-n.z:n.id-e.id}function D0(){let n=[],e=0,t=[],i=[],r=[];function o(){e=0,t.length=0,i.length=0,r.length=0}function s(f,h,p,v,E,m){let g=n[e];return g===void 0?(g={id:f.id,object:f,geometry:h,material:p,groupOrder:v,renderOrder:f.renderOrder,z:E,group:m},n[e]=g):(g.id=f.id,g.object=f,g.geometry=h,g.material=p,g.groupOrder=v,g.renderOrder=f.renderOrder,g.z=E,g.group=m),e++,g}function a(f,h,p,v,E,m){let g=s(f,h,p,v,E,m);p.transmission>0?i.push(g):p.transparent===!0?r.push(g):t.push(g)}function c(f,h,p,v,E,m){let g=s(f,h,p,v,E,m);p.transmission>0?i.unshift(g):p.transparent===!0?r.unshift(g):t.unshift(g)}function l(f,h){t.length>1&&t.sort(f||h1),i.length>1&&i.sort(h||A0),r.length>1&&r.sort(h||A0)}function u(){for(let f=e,h=n.length;f<h;f++){let p=n[f];if(p.id===null)break;p.id=null,p.object=null,p.geometry=null,p.material=null,p.group=null}}return{opaque:t,transmissive:i,transparent:r,init:o,push:a,unshift:c,finish:u,sort:l}}function p1(){let n=new WeakMap;function e(i,r){let o=n.get(i),s;return o===void 0?(s=new D0,n.set(i,[s])):r>=o.length?(s=new D0,o.push(s)):s=o[r],s}function t(){n=new WeakMap}return{get:e,dispose:t}}function m1(){let n={};return{get:function(e){if(n[e.id]!==void 0)return n[e.id];let t;switch(e.type){case"DirectionalLight":t={direction:new k,color:new Qe};break;case"SpotLight":t={position:new k,direction:new k,color:new Qe,distance:0,coneCos:0,penumbraCos:0,decay:0};break;case"PointLight":t={position:new k,color:new Qe,distance:0,decay:0};break;case"HemisphereLight":t={direction:new k,skyColor:new Qe,groundColor:new Qe};break;case"RectAreaLight":t={color:new Qe,position:new k,halfWidth:new k,halfHeight:new k};break}return n[e.id]=t,t}}}function g1(){let n={};return{get:function(e){if(n[e.id]!==void 0)return n[e.id];let t;switch(e.type){case"DirectionalLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new nt};break;case"SpotLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new nt};break;case"PointLight":t={shadowIntensity:1,shadowBias:0,shadowNormalBias:0,shadowRadius:1,shadowMapSize:new nt,shadowCameraNear:1,shadowCameraFar:1e3};break}return n[e.id]=t,t}}}var v1=0;function y1(n,e){return(e.castShadow?2:0)-(n.castShadow?2:0)+(e.map?1:0)-(n.map?1:0)}function _1(n){let e=new m1,t=g1(),i={version:0,hash:{directionalLength:-1,pointLength:-1,spotLength:-1,rectAreaLength:-1,hemiLength:-1,numDirectionalShadows:-1,numPointShadows:-1,numSpotShadows:-1,numSpotMaps:-1,numLightProbes:-1},ambient:[0,0,0],probe:[],directional:[],directionalShadow:[],directionalShadowMap:[],directionalShadowMatrix:[],spot:[],spotLightMap:[],spotShadow:[],spotShadowMap:[],spotLightMatrix:[],rectArea:[],rectAreaLTC1:null,rectAreaLTC2:null,point:[],pointShadow:[],pointShadowMap:[],pointShadowMatrix:[],hemi:[],numSpotLightShadowsWithMaps:0,numLightProbes:0};for(let l=0;l<9;l++)i.probe.push(new k);let r=new k,o=new Dt,s=new Dt;function a(l){let u=0,f=0,h=0;for(let se=0;se<9;se++)i.probe[se].set(0,0,0);let p=0,v=0,E=0,m=0,g=0,C=0,M=0,I=0,B=0,N=0,A=0;l.sort(y1);for(let se=0,y=l.length;se<y;se++){let S=l[se],W=S.color,z=S.intensity,$=S.distance,ee=S.shadow&&S.shadow.map?S.shadow.map.texture:null;if(S.isAmbientLight)u+=W.r*z,f+=W.g*z,h+=W.b*z;else if(S.isLightProbe){for(let V=0;V<9;V++)i.probe[V].addScaledVector(S.sh.coefficients[V],z);A++}else if(S.isDirectionalLight){let V=e.get(S);if(V.color.copy(S.color).multiplyScalar(S.intensity),S.castShadow){let ie=S.shadow,j=t.get(S);j.shadowIntensity=ie.intensity,j.shadowBias=ie.bias,j.shadowNormalBias=ie.normalBias,j.shadowRadius=ie.radius,j.shadowMapSize=ie.mapSize,i.directionalShadow[p]=j,i.directionalShadowMap[p]=ee,i.directionalShadowMatrix[p]=S.shadow.matrix,C++}i.directional[p]=V,p++}else if(S.isSpotLight){let V=e.get(S);V.position.setFromMatrixPosition(S.matrixWorld),V.color.copy(W).multiplyScalar(z),V.distance=$,V.coneCos=Math.cos(S.angle),V.penumbraCos=Math.cos(S.angle*(1-S.penumbra)),V.decay=S.decay,i.spot[E]=V;let ie=S.shadow;if(S.map&&(i.spotLightMap[B]=S.map,B++,ie.updateMatrices(S),S.castShadow&&N++),i.spotLightMatrix[E]=ie.matrix,S.castShadow){let j=t.get(S);j.shadowIntensity=ie.intensity,j.shadowBias=ie.bias,j.shadowNormalBias=ie.normalBias,j.shadowRadius=ie.radius,j.shadowMapSize=ie.mapSize,i.spotShadow[E]=j,i.spotShadowMap[E]=ee,I++}E++}else if(S.isRectAreaLight){let V=e.get(S);V.color.copy(W).multiplyScalar(z),V.halfWidth.set(S.width*.5,0,0),V.halfHeight.set(0,S.height*.5,0),i.rectArea[m]=V,m++}else if(S.isPointLight){let V=e.get(S);if(V.color.copy(S.color).multiplyScalar(S.intensity),V.distance=S.distance,V.decay=S.decay,S.castShadow){let ie=S.shadow,j=t.get(S);j.shadowIntensity=ie.intensity,j.shadowBias=ie.bias,j.shadowNormalBias=ie.normalBias,j.shadowRadius=ie.radius,j.shadowMapSize=ie.mapSize,j.shadowCameraNear=ie.camera.near,j.shadowCameraFar=ie.camera.far,i.pointShadow[v]=j,i.pointShadowMap[v]=ee,i.pointShadowMatrix[v]=S.shadow.matrix,M++}i.point[v]=V,v++}else if(S.isHemisphereLight){let V=e.get(S);V.skyColor.copy(S.color).multiplyScalar(z),V.groundColor.copy(S.groundColor).multiplyScalar(z),i.hemi[g]=V,g++}}m>0&&(n.has("OES_texture_float_linear")===!0?(i.rectAreaLTC1=ae.LTC_FLOAT_1,i.rectAreaLTC2=ae.LTC_FLOAT_2):(i.rectAreaLTC1=ae.LTC_HALF_1,i.rectAreaLTC2=ae.LTC_HALF_2)),i.ambient[0]=u,i.ambient[1]=f,i.ambient[2]=h;let H=i.hash;(H.directionalLength!==p||H.pointLength!==v||H.spotLength!==E||H.rectAreaLength!==m||H.hemiLength!==g||H.numDirectionalShadows!==C||H.numPointShadows!==M||H.numSpotShadows!==I||H.numSpotMaps!==B||H.numLightProbes!==A)&&(i.directional.length=p,i.spot.length=E,i.rectArea.length=m,i.point.length=v,i.hemi.length=g,i.directionalShadow.length=C,i.directionalShadowMap.length=C,i.pointShadow.length=M,i.pointShadowMap.length=M,i.spotShadow.length=I,i.spotShadowMap.length=I,i.directionalShadowMatrix.length=C,i.pointShadowMatrix.length=M,i.spotLightMatrix.length=I+B-N,i.spotLightMap.length=B,i.numSpotLightShadowsWithMaps=N,i.numLightProbes=A,H.directionalLength=p,H.pointLength=v,H.spotLength=E,H.rectAreaLength=m,H.hemiLength=g,H.numDirectionalShadows=C,H.numPointShadows=M,H.numSpotShadows=I,H.numSpotMaps=B,H.numLightProbes=A,i.version=v1++)}function c(l,u){let f=0,h=0,p=0,v=0,E=0,m=u.matrixWorldInverse;for(let g=0,C=l.length;g<C;g++){let M=l[g];if(M.isDirectionalLight){let I=i.directional[f];I.direction.setFromMatrixPosition(M.matrixWorld),r.setFromMatrixPosition(M.target.matrixWorld),I.direction.sub(r),I.direction.transformDirection(m),f++}else if(M.isSpotLight){let I=i.spot[p];I.position.setFromMatrixPosition(M.matrixWorld),I.position.applyMatrix4(m),I.direction.setFromMatrixPosition(M.matrixWorld),r.setFromMatrixPosition(M.target.matrixWorld),I.direction.sub(r),I.direction.transformDirection(m),p++}else if(M.isRectAreaLight){let I=i.rectArea[v];I.position.setFromMatrixPosition(M.matrixWorld),I.position.applyMatrix4(m),s.identity(),o.copy(M.matrixWorld),o.premultiply(m),s.extractRotation(o),I.halfWidth.set(M.width*.5,0,0),I.halfHeight.set(0,M.height*.5,0),I.halfWidth.applyMatrix4(s),I.halfHeight.applyMatrix4(s),v++}else if(M.isPointLight){let I=i.point[h];I.position.setFromMatrixPosition(M.matrixWorld),I.position.applyMatrix4(m),h++}else if(M.isHemisphereLight){let I=i.hemi[E];I.direction.setFromMatrixPosition(M.matrixWorld),I.direction.transformDirection(m),E++}}}return{setup:a,setupView:c,state:i}}function R0(n){let e=new _1(n),t=[],i=[];function r(u){l.camera=u,t.length=0,i.length=0}function o(u){t.push(u)}function s(u){i.push(u)}function a(){e.setup(t)}function c(u){e.setupView(t,u)}let l={lightsArray:t,shadowsArray:i,camera:null,lights:e,transmissionRenderTarget:{}};return{init:r,state:l,setupLights:a,setupLightsView:c,pushLight:o,pushShadow:s}}function x1(n){let e=new WeakMap;function t(r,o=0){let s=e.get(r),a;return s===void 0?(a=new R0(n),e.set(r,[a])):o>=s.length?(a=new R0(n),s.push(a)):a=s[o],a}function i(){e=new WeakMap}return{get:t,dispose:i}}var Vp=class extends qr{constructor(e){super(),this.isMeshDepthMaterial=!0,this.type="MeshDepthMaterial",this.depthPacking=TT,this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.wireframe=!1,this.wireframeLinewidth=1,this.setValues(e)}copy(e){return super.copy(e),this.depthPacking=e.depthPacking,this.map=e.map,this.alphaMap=e.alphaMap,this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this}},zp=class extends qr{constructor(e){super(),this.isMeshDistanceMaterial=!0,this.type="MeshDistanceMaterial",this.map=null,this.alphaMap=null,this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.setValues(e)}copy(e){return super.copy(e),this.map=e.map,this.alphaMap=e.alphaMap,this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this}},E1=`void main() {
	gl_Position = vec4( position, 1.0 );
}`,S1=`uniform sampler2D shadow_pass;
uniform vec2 resolution;
uniform float radius;
#include <packing>
void main() {
	const float samples = float( VSM_SAMPLES );
	float mean = 0.0;
	float squared_mean = 0.0;
	float uvStride = samples <= 1.0 ? 0.0 : 2.0 / ( samples - 1.0 );
	float uvStart = samples <= 1.0 ? 0.0 : - 1.0;
	for ( float i = 0.0; i < samples; i ++ ) {
		float uvOffset = uvStart + i * uvStride;
		#ifdef HORIZONTAL_PASS
			vec2 distribution = unpackRGBATo2Half( texture2D( shadow_pass, ( gl_FragCoord.xy + vec2( uvOffset, 0.0 ) * radius ) / resolution ) );
			mean += distribution.x;
			squared_mean += distribution.y * distribution.y + distribution.x * distribution.x;
		#else
			float depth = unpackRGBAToDepth( texture2D( shadow_pass, ( gl_FragCoord.xy + vec2( 0.0, uvOffset ) * radius ) / resolution ) );
			mean += depth;
			squared_mean += depth * depth;
		#endif
	}
	mean = mean / samples;
	squared_mean = squared_mean / samples;
	float std_dev = sqrt( squared_mean - mean * mean );
	gl_FragColor = pack2HalfToRGBA( vec2( mean, std_dev ) );
}`;function b1(n,e,t){let i=new aa,r=new nt,o=new nt,s=new At,a=new Vp({depthPacking:CT}),c=new zp,l={},u=t.maxTextureSize,f={[rr]:fn,[fn]:rr,[Yn]:Yn},h=new ui({defines:{VSM_SAMPLES:8},uniforms:{shadow_pass:{value:null},resolution:{value:new nt},radius:{value:4}},vertexShader:E1,fragmentShader:S1}),p=h.clone();p.defines.HORIZONTAL_PASS=1;let v=new Bi;v.setAttribute("position",new hn(new Float32Array([-1,-1,.5,3,-1,.5,-1,3,.5]),3));let E=new dn(v,h),m=this;this.enabled=!1,this.autoUpdate=!0,this.needsUpdate=!1,this.type=B0;let g=this.type;this.render=function(N,A,H){if(m.enabled===!1||m.autoUpdate===!1&&m.needsUpdate===!1||N.length===0)return;let se=n.getRenderTarget(),y=n.getActiveCubeFace(),S=n.getActiveMipmapLevel(),W=n.state;W.setBlending(nr),W.buffers.color.setClear(1,1,1,1),W.buffers.depth.setTest(!0),W.setScissorTest(!1);let z=g!==Ni&&this.type===Ni,$=g===Ni&&this.type!==Ni;for(let ee=0,V=N.length;ee<V;ee++){let ie=N[ee],j=ie.shadow;if(j===void 0){console.warn("THREE.WebGLShadowMap:",ie,"has no shadow.");continue}if(j.autoUpdate===!1&&j.needsUpdate===!1)continue;r.copy(j.mapSize);let pe=j.getFrameExtents();if(r.multiply(pe),o.copy(j.mapSize),(r.x>u||r.y>u)&&(r.x>u&&(o.x=Math.floor(u/pe.x),r.x=o.x*pe.x,j.mapSize.x=o.x),r.y>u&&(o.y=Math.floor(u/pe.y),r.y=o.y*pe.y,j.mapSize.y=o.y)),j.map===null||z===!0||$===!0){let be=this.type!==Ni?{minFilter:On,magFilter:On}:{};j.map!==null&&j.map.dispose(),j.map=new Ui(r.x,r.y,be),j.map.texture.name=ie.name+".shadowMap",j.camera.updateProjectionMatrix()}n.setRenderTarget(j.map),n.clear();let me=j.getViewportCount();for(let be=0;be<me;be++){let it=j.getViewport(be);s.set(o.x*it.x,o.y*it.y,o.x*it.z,o.y*it.w),W.viewport(s),j.updateMatrices(ie,be),i=j.getFrustum(),I(A,H,j.camera,ie,this.type)}j.isPointLightShadow!==!0&&this.type===Ni&&C(j,H),j.needsUpdate=!1}g=this.type,m.needsUpdate=!1,n.setRenderTarget(se,y,S)};function C(N,A){let H=e.update(E);h.defines.VSM_SAMPLES!==N.blurSamples&&(h.defines.VSM_SAMPLES=N.blurSamples,p.defines.VSM_SAMPLES=N.blurSamples,h.needsUpdate=!0,p.needsUpdate=!0),N.mapPass===null&&(N.mapPass=new Ui(r.x,r.y)),h.uniforms.shadow_pass.value=N.map.texture,h.uniforms.resolution.value=N.mapSize,h.uniforms.radius.value=N.radius,n.setRenderTarget(N.mapPass),n.clear(),n.renderBufferDirect(A,null,H,h,E,null),p.uniforms.shadow_pass.value=N.mapPass.texture,p.uniforms.resolution.value=N.mapSize,p.uniforms.radius.value=N.radius,n.setRenderTarget(N.map),n.clear(),n.renderBufferDirect(A,null,H,p,E,null)}function M(N,A,H,se){let y=null,S=H.isPointLight===!0?N.customDistanceMaterial:N.customDepthMaterial;if(S!==void 0)y=S;else if(y=H.isPointLight===!0?c:a,n.localClippingEnabled&&A.clipShadows===!0&&Array.isArray(A.clippingPlanes)&&A.clippingPlanes.length!==0||A.displacementMap&&A.displacementScale!==0||A.alphaMap&&A.alphaTest>0||A.map&&A.alphaTest>0){let W=y.uuid,z=A.uuid,$=l[W];$===void 0&&($={},l[W]=$);let ee=$[z];ee===void 0&&(ee=y.clone(),$[z]=ee,A.addEventListener("dispose",B)),y=ee}if(y.visible=A.visible,y.wireframe=A.wireframe,se===Ni?y.side=A.shadowSide!==null?A.shadowSide:A.side:y.side=A.shadowSide!==null?A.shadowSide:f[A.side],y.alphaMap=A.alphaMap,y.alphaTest=A.alphaTest,y.map=A.map,y.clipShadows=A.clipShadows,y.clippingPlanes=A.clippingPlanes,y.clipIntersection=A.clipIntersection,y.displacementMap=A.displacementMap,y.displacementScale=A.displacementScale,y.displacementBias=A.displacementBias,y.wireframeLinewidth=A.wireframeLinewidth,y.linewidth=A.linewidth,H.isPointLight===!0&&y.isMeshDistanceMaterial===!0){let W=n.properties.get(y);W.light=H}return y}function I(N,A,H,se,y){if(N.visible===!1)return;if(N.layers.test(A.layers)&&(N.isMesh||N.isLine||N.isPoints)&&(N.castShadow||N.receiveShadow&&y===Ni)&&(!N.frustumCulled||i.intersectsObject(N))){N.modelViewMatrix.multiplyMatrices(H.matrixWorldInverse,N.matrixWorld);let z=e.update(N),$=N.material;if(Array.isArray($)){let ee=z.groups;for(let V=0,ie=ee.length;V<ie;V++){let j=ee[V],pe=$[j.materialIndex];if(pe&&pe.visible){let me=M(N,pe,se,y);N.onBeforeShadow(n,N,A,H,z,me,j),n.renderBufferDirect(H,null,z,me,N,j),N.onAfterShadow(n,N,A,H,z,me,j)}}}else if($.visible){let ee=M(N,$,se,y);N.onBeforeShadow(n,N,A,H,z,ee,null),n.renderBufferDirect(H,null,z,ee,N,null),N.onAfterShadow(n,N,A,H,z,ee,null)}}let W=N.children;for(let z=0,$=W.length;z<$;z++)I(W[z],A,H,se,y)}function B(N){N.target.removeEventListener("dispose",B);for(let H in l){let se=l[H],y=N.target.uuid;y in se&&(se[y].dispose(),delete se[y])}}}var M1={[Wh]:$h,[qh]:Zh,[Xh]:Kh,[Qo]:Yh,[$h]:Wh,[Zh]:qh,[Kh]:Xh,[Yh]:Qo};function w1(n){function e(){let R=!1,fe=new At,G=null,K=new At(0,0,0,0);return{setMask:function(ue){G!==ue&&!R&&(n.colorMask(ue,ue,ue,ue),G=ue)},setLocked:function(ue){R=ue},setClear:function(ue,he,Ke,Lt,rn){rn===!0&&(ue*=Lt,he*=Lt,Ke*=Lt),fe.set(ue,he,Ke,Lt),K.equals(fe)===!1&&(n.clearColor(ue,he,Ke,Lt),K.copy(fe))},reset:function(){R=!1,G=null,K.set(-1,0,0,0)}}}function t(){let R=!1,fe=!1,G=null,K=null,ue=null;return{setReversed:function(he){fe=he},setTest:function(he){he?Ee(n.DEPTH_TEST):ge(n.DEPTH_TEST)},setMask:function(he){G!==he&&!R&&(n.depthMask(he),G=he)},setFunc:function(he){if(fe&&(he=M1[he]),K!==he){switch(he){case Wh:n.depthFunc(n.NEVER);break;case $h:n.depthFunc(n.ALWAYS);break;case qh:n.depthFunc(n.LESS);break;case Qo:n.depthFunc(n.LEQUAL);break;case Xh:n.depthFunc(n.EQUAL);break;case Yh:n.depthFunc(n.GEQUAL);break;case Zh:n.depthFunc(n.GREATER);break;case Kh:n.depthFunc(n.NOTEQUAL);break;default:n.depthFunc(n.LEQUAL)}K=he}},setLocked:function(he){R=he},setClear:function(he){ue!==he&&(n.clearDepth(he),ue=he)},reset:function(){R=!1,G=null,K=null,ue=null}}}function i(){let R=!1,fe=null,G=null,K=null,ue=null,he=null,Ke=null,Lt=null,rn=null;return{setTest:function(rt){R||(rt?Ee(n.STENCIL_TEST):ge(n.STENCIL_TEST))},setMask:function(rt){fe!==rt&&!R&&(n.stencilMask(rt),fe=rt)},setFunc:function(rt,on,di){(G!==rt||K!==on||ue!==di)&&(n.stencilFunc(rt,on,di),G=rt,K=on,ue=di)},setOp:function(rt,on,di){(he!==rt||Ke!==on||Lt!==di)&&(n.stencilOp(rt,on,di),he=rt,Ke=on,Lt=di)},setLocked:function(rt){R=rt},setClear:function(rt){rn!==rt&&(n.clearStencil(rt),rn=rt)},reset:function(){R=!1,fe=null,G=null,K=null,ue=null,he=null,Ke=null,Lt=null,rn=null}}}let r=new e,o=new t,s=new i,a=new WeakMap,c=new WeakMap,l={},u={},f=new WeakMap,h=[],p=null,v=!1,E=null,m=null,g=null,C=null,M=null,I=null,B=null,N=new Qe(0,0,0),A=0,H=!1,se=null,y=null,S=null,W=null,z=null,$=n.getParameter(n.MAX_COMBINED_TEXTURE_IMAGE_UNITS),ee=!1,V=0,ie=n.getParameter(n.VERSION);ie.indexOf("WebGL")!==-1?(V=parseFloat(/^WebGL (\d)/.exec(ie)[1]),ee=V>=1):ie.indexOf("OpenGL ES")!==-1&&(V=parseFloat(/^OpenGL ES (\d)/.exec(ie)[1]),ee=V>=2);let j=null,pe={},me=n.getParameter(n.SCISSOR_BOX),be=n.getParameter(n.VIEWPORT),it=new At().fromArray(me),ut=new At().fromArray(be);function q(R,fe,G,K){let ue=new Uint8Array(4),he=n.createTexture();n.bindTexture(R,he),n.texParameteri(R,n.TEXTURE_MIN_FILTER,n.NEAREST),n.texParameteri(R,n.TEXTURE_MAG_FILTER,n.NEAREST);for(let Ke=0;Ke<G;Ke++)R===n.TEXTURE_3D||R===n.TEXTURE_2D_ARRAY?n.texImage3D(fe,0,n.RGBA,1,1,K,0,n.RGBA,n.UNSIGNED_BYTE,ue):n.texImage2D(fe+Ke,0,n.RGBA,1,1,0,n.RGBA,n.UNSIGNED_BYTE,ue);return he}let te={};te[n.TEXTURE_2D]=q(n.TEXTURE_2D,n.TEXTURE_2D,1),te[n.TEXTURE_CUBE_MAP]=q(n.TEXTURE_CUBE_MAP,n.TEXTURE_CUBE_MAP_POSITIVE_X,6),te[n.TEXTURE_2D_ARRAY]=q(n.TEXTURE_2D_ARRAY,n.TEXTURE_2D_ARRAY,1,1),te[n.TEXTURE_3D]=q(n.TEXTURE_3D,n.TEXTURE_3D,1,1),r.setClear(0,0,0,1),o.setClear(1),s.setClear(0),Ee(n.DEPTH_TEST),o.setFunc(Qo),qe(!1),et(F_),Ee(n.CULL_FACE),D(nr);function Ee(R){l[R]!==!0&&(n.enable(R),l[R]=!0)}function ge(R){l[R]!==!1&&(n.disable(R),l[R]=!1)}function He(R,fe){return u[R]!==fe?(n.bindFramebuffer(R,fe),u[R]=fe,R===n.DRAW_FRAMEBUFFER&&(u[n.FRAMEBUFFER]=fe),R===n.FRAMEBUFFER&&(u[n.DRAW_FRAMEBUFFER]=fe),!0):!1}function Pe(R,fe){let G=h,K=!1;if(R){G=f.get(fe),G===void 0&&(G=[],f.set(fe,G));let ue=R.textures;if(G.length!==ue.length||G[0]!==n.COLOR_ATTACHMENT0){for(let he=0,Ke=ue.length;he<Ke;he++)G[he]=n.COLOR_ATTACHMENT0+he;G.length=ue.length,K=!0}}else G[0]!==n.BACK&&(G[0]=n.BACK,K=!0);K&&n.drawBuffers(G)}function Ye(R){return p!==R?(n.useProgram(R),p=R,!0):!1}let pt={[Hr]:n.FUNC_ADD,[eT]:n.FUNC_SUBTRACT,[tT]:n.FUNC_REVERSE_SUBTRACT};pt[nT]=n.MIN,pt[iT]=n.MAX;let Ze={[rT]:n.ZERO,[oT]:n.ONE,[sT]:n.SRC_COLOR,[Gh]:n.SRC_ALPHA,[fT]:n.SRC_ALPHA_SATURATE,[uT]:n.DST_COLOR,[cT]:n.DST_ALPHA,[aT]:n.ONE_MINUS_SRC_COLOR,[jh]:n.ONE_MINUS_SRC_ALPHA,[dT]:n.ONE_MINUS_DST_COLOR,[lT]:n.ONE_MINUS_DST_ALPHA,[hT]:n.CONSTANT_COLOR,[pT]:n.ONE_MINUS_CONSTANT_COLOR,[mT]:n.CONSTANT_ALPHA,[gT]:n.ONE_MINUS_CONSTANT_ALPHA};function D(R,fe,G,K,ue,he,Ke,Lt,rn,rt){if(R===nr){v===!0&&(ge(n.BLEND),v=!1);return}if(v===!1&&(Ee(n.BLEND),v=!0),R!==Qw){if(R!==E||rt!==H){if((m!==Hr||M!==Hr)&&(n.blendEquation(n.FUNC_ADD),m=Hr,M=Hr),rt)switch(R){case Yo:n.blendFuncSeparate(n.ONE,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case U_:n.blendFunc(n.ONE,n.ONE);break;case B_:n.blendFuncSeparate(n.ZERO,n.ONE_MINUS_SRC_COLOR,n.ZERO,n.ONE);break;case H_:n.blendFuncSeparate(n.ZERO,n.SRC_COLOR,n.ZERO,n.SRC_ALPHA);break;default:console.error("THREE.WebGLState: Invalid blending: ",R);break}else switch(R){case Yo:n.blendFuncSeparate(n.SRC_ALPHA,n.ONE_MINUS_SRC_ALPHA,n.ONE,n.ONE_MINUS_SRC_ALPHA);break;case U_:n.blendFunc(n.SRC_ALPHA,n.ONE);break;case B_:n.blendFuncSeparate(n.ZERO,n.ONE_MINUS_SRC_COLOR,n.ZERO,n.ONE);break;case H_:n.blendFunc(n.ZERO,n.SRC_COLOR);break;default:console.error("THREE.WebGLState: Invalid blending: ",R);break}g=null,C=null,I=null,B=null,N.set(0,0,0),A=0,E=R,H=rt}return}ue=ue||fe,he=he||G,Ke=Ke||K,(fe!==m||ue!==M)&&(n.blendEquationSeparate(pt[fe],pt[ue]),m=fe,M=ue),(G!==g||K!==C||he!==I||Ke!==B)&&(n.blendFuncSeparate(Ze[G],Ze[K],Ze[he],Ze[Ke]),g=G,C=K,I=he,B=Ke),(Lt.equals(N)===!1||rn!==A)&&(n.blendColor(Lt.r,Lt.g,Lt.b,rn),N.copy(Lt),A=rn),E=R,H=!1}function gn(R,fe){R.side===Yn?ge(n.CULL_FACE):Ee(n.CULL_FACE);let G=R.side===fn;fe&&(G=!G),qe(G),R.blending===Yo&&R.transparent===!1?D(nr):D(R.blending,R.blendEquation,R.blendSrc,R.blendDst,R.blendEquationAlpha,R.blendSrcAlpha,R.blendDstAlpha,R.blendColor,R.blendAlpha,R.premultipliedAlpha),o.setFunc(R.depthFunc),o.setTest(R.depthTest),o.setMask(R.depthWrite),r.setMask(R.colorWrite);let K=R.stencilWrite;s.setTest(K),K&&(s.setMask(R.stencilWriteMask),s.setFunc(R.stencilFunc,R.stencilRef,R.stencilFuncMask),s.setOp(R.stencilFail,R.stencilZFail,R.stencilZPass)),xt(R.polygonOffset,R.polygonOffsetFactor,R.polygonOffsetUnits),R.alphaToCoverage===!0?Ee(n.SAMPLE_ALPHA_TO_COVERAGE):ge(n.SAMPLE_ALPHA_TO_COVERAGE)}function qe(R){se!==R&&(R?n.frontFace(n.CW):n.frontFace(n.CCW),se=R)}function et(R){R!==Zw?(Ee(n.CULL_FACE),R!==y&&(R===F_?n.cullFace(n.BACK):R===Kw?n.cullFace(n.FRONT):n.cullFace(n.FRONT_AND_BACK))):ge(n.CULL_FACE),y=R}function Oe(R){R!==S&&(ee&&n.lineWidth(R),S=R)}function xt(R,fe,G){R?(Ee(n.POLYGON_OFFSET_FILL),(W!==fe||z!==G)&&(n.polygonOffset(fe,G),W=fe,z=G)):ge(n.POLYGON_OFFSET_FILL)}function Ue(R){R?Ee(n.SCISSOR_TEST):ge(n.SCISSOR_TEST)}function T(R){R===void 0&&(R=n.TEXTURE0+$-1),j!==R&&(n.activeTexture(R),j=R)}function _(R,fe,G){G===void 0&&(j===null?G=n.TEXTURE0+$-1:G=j);let K=pe[G];K===void 0&&(K={type:void 0,texture:void 0},pe[G]=K),(K.type!==R||K.texture!==fe)&&(j!==G&&(n.activeTexture(G),j=G),n.bindTexture(R,fe||te[R]),K.type=R,K.texture=fe)}function O(){let R=pe[j];R!==void 0&&R.type!==void 0&&(n.bindTexture(R.type,null),R.type=void 0,R.texture=void 0)}function Y(){try{n.compressedTexImage2D.apply(n,arguments)}catch(R){console.error("THREE.WebGLState:",R)}}function J(){try{n.compressedTexImage3D.apply(n,arguments)}catch(R){console.error("THREE.WebGLState:",R)}}function X(){try{n.texSubImage2D.apply(n,arguments)}catch(R){console.error("THREE.WebGLState:",R)}}function Me(){try{n.texSubImage3D.apply(n,arguments)}catch(R){console.error("THREE.WebGLState:",R)}}function le(){try{n.compressedTexSubImage2D.apply(n,arguments)}catch(R){console.error("THREE.WebGLState:",R)}}function ve(){try{n.compressedTexSubImage3D.apply(n,arguments)}catch(R){console.error("THREE.WebGLState:",R)}}function tt(){try{n.texStorage2D.apply(n,arguments)}catch(R){console.error("THREE.WebGLState:",R)}}function ne(){try{n.texStorage3D.apply(n,arguments)}catch(R){console.error("THREE.WebGLState:",R)}}function ye(){try{n.texImage2D.apply(n,arguments)}catch(R){console.error("THREE.WebGLState:",R)}}function ke(){try{n.texImage3D.apply(n,arguments)}catch(R){console.error("THREE.WebGLState:",R)}}function Fe(R){it.equals(R)===!1&&(n.scissor(R.x,R.y,R.z,R.w),it.copy(R))}function _e(R){ut.equals(R)===!1&&(n.viewport(R.x,R.y,R.z,R.w),ut.copy(R))}function Xe(R,fe){let G=c.get(fe);G===void 0&&(G=new WeakMap,c.set(fe,G));let K=G.get(R);K===void 0&&(K=n.getUniformBlockIndex(fe,R.name),G.set(R,K))}function Ve(R,fe){let K=c.get(fe).get(R);a.get(fe)!==K&&(n.uniformBlockBinding(fe,K,R.__bindingPointIndex),a.set(fe,K))}function _t(){n.disable(n.BLEND),n.disable(n.CULL_FACE),n.disable(n.DEPTH_TEST),n.disable(n.POLYGON_OFFSET_FILL),n.disable(n.SCISSOR_TEST),n.disable(n.STENCIL_TEST),n.disable(n.SAMPLE_ALPHA_TO_COVERAGE),n.blendEquation(n.FUNC_ADD),n.blendFunc(n.ONE,n.ZERO),n.blendFuncSeparate(n.ONE,n.ZERO,n.ONE,n.ZERO),n.blendColor(0,0,0,0),n.colorMask(!0,!0,!0,!0),n.clearColor(0,0,0,0),n.depthMask(!0),n.depthFunc(n.LESS),n.clearDepth(1),n.stencilMask(4294967295),n.stencilFunc(n.ALWAYS,0,4294967295),n.stencilOp(n.KEEP,n.KEEP,n.KEEP),n.clearStencil(0),n.cullFace(n.BACK),n.frontFace(n.CCW),n.polygonOffset(0,0),n.activeTexture(n.TEXTURE0),n.bindFramebuffer(n.FRAMEBUFFER,null),n.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),n.bindFramebuffer(n.READ_FRAMEBUFFER,null),n.useProgram(null),n.lineWidth(1),n.scissor(0,0,n.canvas.width,n.canvas.height),n.viewport(0,0,n.canvas.width,n.canvas.height),l={},j=null,pe={},u={},f=new WeakMap,h=[],p=null,v=!1,E=null,m=null,g=null,C=null,M=null,I=null,B=null,N=new Qe(0,0,0),A=0,H=!1,se=null,y=null,S=null,W=null,z=null,it.set(0,0,n.canvas.width,n.canvas.height),ut.set(0,0,n.canvas.width,n.canvas.height),r.reset(),o.reset(),s.reset()}return{buffers:{color:r,depth:o,stencil:s},enable:Ee,disable:ge,bindFramebuffer:He,drawBuffers:Pe,useProgram:Ye,setBlending:D,setMaterial:gn,setFlipSided:qe,setCullFace:et,setLineWidth:Oe,setPolygonOffset:xt,setScissorTest:Ue,activeTexture:T,bindTexture:_,unbindTexture:O,compressedTexImage2D:Y,compressedTexImage3D:J,texImage2D:ye,texImage3D:ke,updateUBOMapping:Xe,uniformBlockBinding:Ve,texStorage2D:tt,texStorage3D:ne,texSubImage2D:X,texSubImage3D:Me,compressedTexSubImage2D:le,compressedTexSubImage3D:ve,scissor:Fe,viewport:_e,reset:_t}}function N0(n,e,t,i){let r=T1(i);switch(t){case W0:return n*e;case q0:return n*e;case X0:return n*e*2;case Y0:return n*e/r.components*r.byteLength;case lm:return n*e/r.components*r.byteLength;case Z0:return n*e*2/r.components*r.byteLength;case um:return n*e*2/r.components*r.byteLength;case $0:return n*e*3/r.components*r.byteLength;case Kn:return n*e*4/r.components*r.byteLength;case dm:return n*e*4/r.components*r.byteLength;case El:case Sl:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*8;case bl:case Ml:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case ip:case op:return Math.max(n,16)*Math.max(e,8)/4;case np:case rp:return Math.max(n,8)*Math.max(e,8)/2;case sp:case ap:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*8;case cp:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case lp:return Math.floor((n+3)/4)*Math.floor((e+3)/4)*16;case up:return Math.floor((n+4)/5)*Math.floor((e+3)/4)*16;case dp:return Math.floor((n+4)/5)*Math.floor((e+4)/5)*16;case fp:return Math.floor((n+5)/6)*Math.floor((e+4)/5)*16;case hp:return Math.floor((n+5)/6)*Math.floor((e+5)/6)*16;case pp:return Math.floor((n+7)/8)*Math.floor((e+4)/5)*16;case mp:return Math.floor((n+7)/8)*Math.floor((e+5)/6)*16;case gp:return Math.floor((n+7)/8)*Math.floor((e+7)/8)*16;case vp:return Math.floor((n+9)/10)*Math.floor((e+4)/5)*16;case yp:return Math.floor((n+9)/10)*Math.floor((e+5)/6)*16;case _p:return Math.floor((n+9)/10)*Math.floor((e+7)/8)*16;case xp:return Math.floor((n+9)/10)*Math.floor((e+9)/10)*16;case Ep:return Math.floor((n+11)/12)*Math.floor((e+9)/10)*16;case Sp:return Math.floor((n+11)/12)*Math.floor((e+11)/12)*16;case wl:case bp:case Mp:return Math.ceil(n/4)*Math.ceil(e/4)*16;case K0:case wp:return Math.ceil(n/4)*Math.ceil(e/4)*8;case Tp:case Cp:return Math.ceil(n/4)*Math.ceil(e/4)*16}throw new Error(`Unable to determine texture byte length for ${t} format.`)}function T1(n){switch(n){case Fi:case z0:return{byteLength:1,components:1};case ia:case G0:case la:return{byteLength:2,components:1};case am:case cm:return{byteLength:2,components:4};case Wr:case sm:case Li:return{byteLength:4,components:1};case j0:return{byteLength:4,components:3}}throw new Error(`Unknown texture type ${n}.`)}function C1(n,e,t,i,r,o,s){let a=e.has("WEBGL_multisampled_render_to_texture")?e.get("WEBGL_multisampled_render_to_texture"):null,c=typeof navigator>"u"?!1:/OculusBrowser/g.test(navigator.userAgent),l=new nt,u=new WeakMap,f,h=new WeakMap,p=!1;try{p=typeof OffscreenCanvas<"u"&&new OffscreenCanvas(1,1).getContext("2d")!==null}catch{}function v(T,_){return p?new OffscreenCanvas(T,_):ra("canvas")}function E(T,_,O){let Y=1,J=Ue(T);if((J.width>O||J.height>O)&&(Y=O/Math.max(J.width,J.height)),Y<1)if(typeof HTMLImageElement<"u"&&T instanceof HTMLImageElement||typeof HTMLCanvasElement<"u"&&T instanceof HTMLCanvasElement||typeof ImageBitmap<"u"&&T instanceof ImageBitmap||typeof VideoFrame<"u"&&T instanceof VideoFrame){let X=Math.floor(Y*J.width),Me=Math.floor(Y*J.height);f===void 0&&(f=v(X,Me));let le=_?v(X,Me):f;return le.width=X,le.height=Me,le.getContext("2d").drawImage(T,0,0,X,Me),console.warn("THREE.WebGLRenderer: Texture has been resized from ("+J.width+"x"+J.height+") to ("+X+"x"+Me+")."),le}else return"data"in T&&console.warn("THREE.WebGLRenderer: Image in DataTexture is too big ("+J.width+"x"+J.height+")."),T;return T}function m(T){return T.generateMipmaps&&T.minFilter!==On&&T.minFilter!==Zn}function g(T){n.generateMipmap(T)}function C(T,_,O,Y,J=!1){if(T!==null){if(n[T]!==void 0)return n[T];console.warn("THREE.WebGLRenderer: Attempt to use non-existing WebGL internal format '"+T+"'")}let X=_;if(_===n.RED&&(O===n.FLOAT&&(X=n.R32F),O===n.HALF_FLOAT&&(X=n.R16F),O===n.UNSIGNED_BYTE&&(X=n.R8)),_===n.RED_INTEGER&&(O===n.UNSIGNED_BYTE&&(X=n.R8UI),O===n.UNSIGNED_SHORT&&(X=n.R16UI),O===n.UNSIGNED_INT&&(X=n.R32UI),O===n.BYTE&&(X=n.R8I),O===n.SHORT&&(X=n.R16I),O===n.INT&&(X=n.R32I)),_===n.RG&&(O===n.FLOAT&&(X=n.RG32F),O===n.HALF_FLOAT&&(X=n.RG16F),O===n.UNSIGNED_BYTE&&(X=n.RG8)),_===n.RG_INTEGER&&(O===n.UNSIGNED_BYTE&&(X=n.RG8UI),O===n.UNSIGNED_SHORT&&(X=n.RG16UI),O===n.UNSIGNED_INT&&(X=n.RG32UI),O===n.BYTE&&(X=n.RG8I),O===n.SHORT&&(X=n.RG16I),O===n.INT&&(X=n.RG32I)),_===n.RGB_INTEGER&&(O===n.UNSIGNED_BYTE&&(X=n.RGB8UI),O===n.UNSIGNED_SHORT&&(X=n.RGB16UI),O===n.UNSIGNED_INT&&(X=n.RGB32UI),O===n.BYTE&&(X=n.RGB8I),O===n.SHORT&&(X=n.RGB16I),O===n.INT&&(X=n.RGB32I)),_===n.RGBA_INTEGER&&(O===n.UNSIGNED_BYTE&&(X=n.RGBA8UI),O===n.UNSIGNED_SHORT&&(X=n.RGBA16UI),O===n.UNSIGNED_INT&&(X=n.RGBA32UI),O===n.BYTE&&(X=n.RGBA8I),O===n.SHORT&&(X=n.RGBA16I),O===n.INT&&(X=n.RGBA32I)),_===n.RGB&&O===n.UNSIGNED_INT_5_9_9_9_REV&&(X=n.RGB9_E5),_===n.RGBA){let Me=J?Il:lt.getTransfer(Y);O===n.FLOAT&&(X=n.RGBA32F),O===n.HALF_FLOAT&&(X=n.RGBA16F),O===n.UNSIGNED_BYTE&&(X=Me===St?n.SRGB8_ALPHA8:n.RGBA8),O===n.UNSIGNED_SHORT_4_4_4_4&&(X=n.RGBA4),O===n.UNSIGNED_SHORT_5_5_5_1&&(X=n.RGB5_A1)}return(X===n.R16F||X===n.R32F||X===n.RG16F||X===n.RG32F||X===n.RGBA16F||X===n.RGBA32F)&&e.get("EXT_color_buffer_float"),X}function M(T,_){let O;return T?_===null||_===Wr||_===ns?O=n.DEPTH24_STENCIL8:_===Li?O=n.DEPTH32F_STENCIL8:_===ia&&(O=n.DEPTH24_STENCIL8,console.warn("DepthTexture: 16 bit depth attachment is not supported with stencil. Using 24-bit attachment.")):_===null||_===Wr||_===ns?O=n.DEPTH_COMPONENT24:_===Li?O=n.DEPTH_COMPONENT32F:_===ia&&(O=n.DEPTH_COMPONENT16),O}function I(T,_){return m(T)===!0||T.isFramebufferTexture&&T.minFilter!==On&&T.minFilter!==Zn?Math.log2(Math.max(_.width,_.height))+1:T.mipmaps!==void 0&&T.mipmaps.length>0?T.mipmaps.length:T.isCompressedTexture&&Array.isArray(T.image)?_.mipmaps.length:1}function B(T){let _=T.target;_.removeEventListener("dispose",B),A(_),_.isVideoTexture&&u.delete(_)}function N(T){let _=T.target;_.removeEventListener("dispose",N),se(_)}function A(T){let _=i.get(T);if(_.__webglInit===void 0)return;let O=T.source,Y=h.get(O);if(Y){let J=Y[_.__cacheKey];J.usedTimes--,J.usedTimes===0&&H(T),Object.keys(Y).length===0&&h.delete(O)}i.remove(T)}function H(T){let _=i.get(T);n.deleteTexture(_.__webglTexture);let O=T.source,Y=h.get(O);delete Y[_.__cacheKey],s.memory.textures--}function se(T){let _=i.get(T);if(T.depthTexture&&T.depthTexture.dispose(),T.isWebGLCubeRenderTarget)for(let Y=0;Y<6;Y++){if(Array.isArray(_.__webglFramebuffer[Y]))for(let J=0;J<_.__webglFramebuffer[Y].length;J++)n.deleteFramebuffer(_.__webglFramebuffer[Y][J]);else n.deleteFramebuffer(_.__webglFramebuffer[Y]);_.__webglDepthbuffer&&n.deleteRenderbuffer(_.__webglDepthbuffer[Y])}else{if(Array.isArray(_.__webglFramebuffer))for(let Y=0;Y<_.__webglFramebuffer.length;Y++)n.deleteFramebuffer(_.__webglFramebuffer[Y]);else n.deleteFramebuffer(_.__webglFramebuffer);if(_.__webglDepthbuffer&&n.deleteRenderbuffer(_.__webglDepthbuffer),_.__webglMultisampledFramebuffer&&n.deleteFramebuffer(_.__webglMultisampledFramebuffer),_.__webglColorRenderbuffer)for(let Y=0;Y<_.__webglColorRenderbuffer.length;Y++)_.__webglColorRenderbuffer[Y]&&n.deleteRenderbuffer(_.__webglColorRenderbuffer[Y]);_.__webglDepthRenderbuffer&&n.deleteRenderbuffer(_.__webglDepthRenderbuffer)}let O=T.textures;for(let Y=0,J=O.length;Y<J;Y++){let X=i.get(O[Y]);X.__webglTexture&&(n.deleteTexture(X.__webglTexture),s.memory.textures--),i.remove(O[Y])}i.remove(T)}let y=0;function S(){y=0}function W(){let T=y;return T>=r.maxTextures&&console.warn("THREE.WebGLTextures: Trying to use "+T+" texture units while this GPU supports only "+r.maxTextures),y+=1,T}function z(T){let _=[];return _.push(T.wrapS),_.push(T.wrapT),_.push(T.wrapR||0),_.push(T.magFilter),_.push(T.minFilter),_.push(T.anisotropy),_.push(T.internalFormat),_.push(T.format),_.push(T.type),_.push(T.generateMipmaps),_.push(T.premultiplyAlpha),_.push(T.flipY),_.push(T.unpackAlignment),_.push(T.colorSpace),_.join()}function $(T,_){let O=i.get(T);if(T.isVideoTexture&&Oe(T),T.isRenderTargetTexture===!1&&T.version>0&&O.__version!==T.version){let Y=T.image;if(Y===null)console.warn("THREE.WebGLRenderer: Texture marked for update but no image data found.");else if(Y.complete===!1)console.warn("THREE.WebGLRenderer: Texture marked for update but image is incomplete");else{ut(O,T,_);return}}t.bindTexture(n.TEXTURE_2D,O.__webglTexture,n.TEXTURE0+_)}function ee(T,_){let O=i.get(T);if(T.version>0&&O.__version!==T.version){ut(O,T,_);return}t.bindTexture(n.TEXTURE_2D_ARRAY,O.__webglTexture,n.TEXTURE0+_)}function V(T,_){let O=i.get(T);if(T.version>0&&O.__version!==T.version){ut(O,T,_);return}t.bindTexture(n.TEXTURE_3D,O.__webglTexture,n.TEXTURE0+_)}function ie(T,_){let O=i.get(T);if(T.version>0&&O.__version!==T.version){q(O,T,_);return}t.bindTexture(n.TEXTURE_CUBE_MAP,O.__webglTexture,n.TEXTURE0+_)}let j={[ep]:n.REPEAT,[Gr]:n.CLAMP_TO_EDGE,[tp]:n.MIRRORED_REPEAT},pe={[On]:n.NEAREST,[wT]:n.NEAREST_MIPMAP_NEAREST,[Qc]:n.NEAREST_MIPMAP_LINEAR,[Zn]:n.LINEAR,[dh]:n.LINEAR_MIPMAP_NEAREST,[jr]:n.LINEAR_MIPMAP_LINEAR},me={[AT]:n.NEVER,[OT]:n.ALWAYS,[DT]:n.LESS,[Q0]:n.LEQUAL,[RT]:n.EQUAL,[LT]:n.GEQUAL,[NT]:n.GREATER,[PT]:n.NOTEQUAL};function be(T,_){if(_.type===Li&&e.has("OES_texture_float_linear")===!1&&(_.magFilter===Zn||_.magFilter===dh||_.magFilter===Qc||_.magFilter===jr||_.minFilter===Zn||_.minFilter===dh||_.minFilter===Qc||_.minFilter===jr)&&console.warn("THREE.WebGLRenderer: Unable to use linear filtering with floating point textures. OES_texture_float_linear not supported on this device."),n.texParameteri(T,n.TEXTURE_WRAP_S,j[_.wrapS]),n.texParameteri(T,n.TEXTURE_WRAP_T,j[_.wrapT]),(T===n.TEXTURE_3D||T===n.TEXTURE_2D_ARRAY)&&n.texParameteri(T,n.TEXTURE_WRAP_R,j[_.wrapR]),n.texParameteri(T,n.TEXTURE_MAG_FILTER,pe[_.magFilter]),n.texParameteri(T,n.TEXTURE_MIN_FILTER,pe[_.minFilter]),_.compareFunction&&(n.texParameteri(T,n.TEXTURE_COMPARE_MODE,n.COMPARE_REF_TO_TEXTURE),n.texParameteri(T,n.TEXTURE_COMPARE_FUNC,me[_.compareFunction])),e.has("EXT_texture_filter_anisotropic")===!0){if(_.magFilter===On||_.minFilter!==Qc&&_.minFilter!==jr||_.type===Li&&e.has("OES_texture_float_linear")===!1)return;if(_.anisotropy>1||i.get(_).__currentAnisotropy){let O=e.get("EXT_texture_filter_anisotropic");n.texParameterf(T,O.TEXTURE_MAX_ANISOTROPY_EXT,Math.min(_.anisotropy,r.getMaxAnisotropy())),i.get(_).__currentAnisotropy=_.anisotropy}}}function it(T,_){let O=!1;T.__webglInit===void 0&&(T.__webglInit=!0,_.addEventListener("dispose",B));let Y=_.source,J=h.get(Y);J===void 0&&(J={},h.set(Y,J));let X=z(_);if(X!==T.__cacheKey){J[X]===void 0&&(J[X]={texture:n.createTexture(),usedTimes:0},s.memory.textures++,O=!0),J[X].usedTimes++;let Me=J[T.__cacheKey];Me!==void 0&&(J[T.__cacheKey].usedTimes--,Me.usedTimes===0&&H(_)),T.__cacheKey=X,T.__webglTexture=J[X].texture}return O}function ut(T,_,O){let Y=n.TEXTURE_2D;(_.isDataArrayTexture||_.isCompressedArrayTexture)&&(Y=n.TEXTURE_2D_ARRAY),_.isData3DTexture&&(Y=n.TEXTURE_3D);let J=it(T,_),X=_.source;t.bindTexture(Y,T.__webglTexture,n.TEXTURE0+O);let Me=i.get(X);if(X.version!==Me.__version||J===!0){t.activeTexture(n.TEXTURE0+O);let le=lt.getPrimaries(lt.workingColorSpace),ve=_.colorSpace===er?null:lt.getPrimaries(_.colorSpace),tt=_.colorSpace===er||le===ve?n.NONE:n.BROWSER_DEFAULT_WEBGL;n.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,_.flipY),n.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,_.premultiplyAlpha),n.pixelStorei(n.UNPACK_ALIGNMENT,_.unpackAlignment),n.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,tt);let ne=E(_.image,!1,r.maxTextureSize);ne=xt(_,ne);let ye=o.convert(_.format,_.colorSpace),ke=o.convert(_.type),Fe=C(_.internalFormat,ye,ke,_.colorSpace,_.isVideoTexture);be(Y,_);let _e,Xe=_.mipmaps,Ve=_.isVideoTexture!==!0,_t=Me.__version===void 0||J===!0,R=X.dataReady,fe=I(_,ne);if(_.isDepthTexture)Fe=M(_.format===is,_.type),_t&&(Ve?t.texStorage2D(n.TEXTURE_2D,1,Fe,ne.width,ne.height):t.texImage2D(n.TEXTURE_2D,0,Fe,ne.width,ne.height,0,ye,ke,null));else if(_.isDataTexture)if(Xe.length>0){Ve&&_t&&t.texStorage2D(n.TEXTURE_2D,fe,Fe,Xe[0].width,Xe[0].height);for(let G=0,K=Xe.length;G<K;G++)_e=Xe[G],Ve?R&&t.texSubImage2D(n.TEXTURE_2D,G,0,0,_e.width,_e.height,ye,ke,_e.data):t.texImage2D(n.TEXTURE_2D,G,Fe,_e.width,_e.height,0,ye,ke,_e.data);_.generateMipmaps=!1}else Ve?(_t&&t.texStorage2D(n.TEXTURE_2D,fe,Fe,ne.width,ne.height),R&&t.texSubImage2D(n.TEXTURE_2D,0,0,0,ne.width,ne.height,ye,ke,ne.data)):t.texImage2D(n.TEXTURE_2D,0,Fe,ne.width,ne.height,0,ye,ke,ne.data);else if(_.isCompressedTexture)if(_.isCompressedArrayTexture){Ve&&_t&&t.texStorage3D(n.TEXTURE_2D_ARRAY,fe,Fe,Xe[0].width,Xe[0].height,ne.depth);for(let G=0,K=Xe.length;G<K;G++)if(_e=Xe[G],_.format!==Kn)if(ye!==null)if(Ve){if(R)if(_.layerUpdates.size>0){let ue=N0(_e.width,_e.height,_.format,_.type);for(let he of _.layerUpdates){let Ke=_e.data.subarray(he*ue/_e.data.BYTES_PER_ELEMENT,(he+1)*ue/_e.data.BYTES_PER_ELEMENT);t.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,G,0,0,he,_e.width,_e.height,1,ye,Ke,0,0)}_.clearLayerUpdates()}else t.compressedTexSubImage3D(n.TEXTURE_2D_ARRAY,G,0,0,0,_e.width,_e.height,ne.depth,ye,_e.data,0,0)}else t.compressedTexImage3D(n.TEXTURE_2D_ARRAY,G,Fe,_e.width,_e.height,ne.depth,0,_e.data,0,0);else console.warn("THREE.WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()");else Ve?R&&t.texSubImage3D(n.TEXTURE_2D_ARRAY,G,0,0,0,_e.width,_e.height,ne.depth,ye,ke,_e.data):t.texImage3D(n.TEXTURE_2D_ARRAY,G,Fe,_e.width,_e.height,ne.depth,0,ye,ke,_e.data)}else{Ve&&_t&&t.texStorage2D(n.TEXTURE_2D,fe,Fe,Xe[0].width,Xe[0].height);for(let G=0,K=Xe.length;G<K;G++)_e=Xe[G],_.format!==Kn?ye!==null?Ve?R&&t.compressedTexSubImage2D(n.TEXTURE_2D,G,0,0,_e.width,_e.height,ye,_e.data):t.compressedTexImage2D(n.TEXTURE_2D,G,Fe,_e.width,_e.height,0,_e.data):console.warn("THREE.WebGLRenderer: Attempt to load unsupported compressed texture format in .uploadTexture()"):Ve?R&&t.texSubImage2D(n.TEXTURE_2D,G,0,0,_e.width,_e.height,ye,ke,_e.data):t.texImage2D(n.TEXTURE_2D,G,Fe,_e.width,_e.height,0,ye,ke,_e.data)}else if(_.isDataArrayTexture)if(Ve){if(_t&&t.texStorage3D(n.TEXTURE_2D_ARRAY,fe,Fe,ne.width,ne.height,ne.depth),R)if(_.layerUpdates.size>0){let G=N0(ne.width,ne.height,_.format,_.type);for(let K of _.layerUpdates){let ue=ne.data.subarray(K*G/ne.data.BYTES_PER_ELEMENT,(K+1)*G/ne.data.BYTES_PER_ELEMENT);t.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,K,ne.width,ne.height,1,ye,ke,ue)}_.clearLayerUpdates()}else t.texSubImage3D(n.TEXTURE_2D_ARRAY,0,0,0,0,ne.width,ne.height,ne.depth,ye,ke,ne.data)}else t.texImage3D(n.TEXTURE_2D_ARRAY,0,Fe,ne.width,ne.height,ne.depth,0,ye,ke,ne.data);else if(_.isData3DTexture)Ve?(_t&&t.texStorage3D(n.TEXTURE_3D,fe,Fe,ne.width,ne.height,ne.depth),R&&t.texSubImage3D(n.TEXTURE_3D,0,0,0,0,ne.width,ne.height,ne.depth,ye,ke,ne.data)):t.texImage3D(n.TEXTURE_3D,0,Fe,ne.width,ne.height,ne.depth,0,ye,ke,ne.data);else if(_.isFramebufferTexture){if(_t)if(Ve)t.texStorage2D(n.TEXTURE_2D,fe,Fe,ne.width,ne.height);else{let G=ne.width,K=ne.height;for(let ue=0;ue<fe;ue++)t.texImage2D(n.TEXTURE_2D,ue,Fe,G,K,0,ye,ke,null),G>>=1,K>>=1}}else if(Xe.length>0){if(Ve&&_t){let G=Ue(Xe[0]);t.texStorage2D(n.TEXTURE_2D,fe,Fe,G.width,G.height)}for(let G=0,K=Xe.length;G<K;G++)_e=Xe[G],Ve?R&&t.texSubImage2D(n.TEXTURE_2D,G,0,0,ye,ke,_e):t.texImage2D(n.TEXTURE_2D,G,Fe,ye,ke,_e);_.generateMipmaps=!1}else if(Ve){if(_t){let G=Ue(ne);t.texStorage2D(n.TEXTURE_2D,fe,Fe,G.width,G.height)}R&&t.texSubImage2D(n.TEXTURE_2D,0,0,0,ye,ke,ne)}else t.texImage2D(n.TEXTURE_2D,0,Fe,ye,ke,ne);m(_)&&g(Y),Me.__version=X.version,_.onUpdate&&_.onUpdate(_)}T.__version=_.version}function q(T,_,O){if(_.image.length!==6)return;let Y=it(T,_),J=_.source;t.bindTexture(n.TEXTURE_CUBE_MAP,T.__webglTexture,n.TEXTURE0+O);let X=i.get(J);if(J.version!==X.__version||Y===!0){t.activeTexture(n.TEXTURE0+O);let Me=lt.getPrimaries(lt.workingColorSpace),le=_.colorSpace===er?null:lt.getPrimaries(_.colorSpace),ve=_.colorSpace===er||Me===le?n.NONE:n.BROWSER_DEFAULT_WEBGL;n.pixelStorei(n.UNPACK_FLIP_Y_WEBGL,_.flipY),n.pixelStorei(n.UNPACK_PREMULTIPLY_ALPHA_WEBGL,_.premultiplyAlpha),n.pixelStorei(n.UNPACK_ALIGNMENT,_.unpackAlignment),n.pixelStorei(n.UNPACK_COLORSPACE_CONVERSION_WEBGL,ve);let tt=_.isCompressedTexture||_.image[0].isCompressedTexture,ne=_.image[0]&&_.image[0].isDataTexture,ye=[];for(let K=0;K<6;K++)!tt&&!ne?ye[K]=E(_.image[K],!0,r.maxCubemapSize):ye[K]=ne?_.image[K].image:_.image[K],ye[K]=xt(_,ye[K]);let ke=ye[0],Fe=o.convert(_.format,_.colorSpace),_e=o.convert(_.type),Xe=C(_.internalFormat,Fe,_e,_.colorSpace),Ve=_.isVideoTexture!==!0,_t=X.__version===void 0||Y===!0,R=J.dataReady,fe=I(_,ke);be(n.TEXTURE_CUBE_MAP,_);let G;if(tt){Ve&&_t&&t.texStorage2D(n.TEXTURE_CUBE_MAP,fe,Xe,ke.width,ke.height);for(let K=0;K<6;K++){G=ye[K].mipmaps;for(let ue=0;ue<G.length;ue++){let he=G[ue];_.format!==Kn?Fe!==null?Ve?R&&t.compressedTexSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,ue,0,0,he.width,he.height,Fe,he.data):t.compressedTexImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,ue,Xe,he.width,he.height,0,he.data):console.warn("THREE.WebGLRenderer: Attempt to load unsupported compressed texture format in .setTextureCube()"):Ve?R&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,ue,0,0,he.width,he.height,Fe,_e,he.data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,ue,Xe,he.width,he.height,0,Fe,_e,he.data)}}}else{if(G=_.mipmaps,Ve&&_t){G.length>0&&fe++;let K=Ue(ye[0]);t.texStorage2D(n.TEXTURE_CUBE_MAP,fe,Xe,K.width,K.height)}for(let K=0;K<6;K++)if(ne){Ve?R&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,0,0,0,ye[K].width,ye[K].height,Fe,_e,ye[K].data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,0,Xe,ye[K].width,ye[K].height,0,Fe,_e,ye[K].data);for(let ue=0;ue<G.length;ue++){let Ke=G[ue].image[K].image;Ve?R&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,ue+1,0,0,Ke.width,Ke.height,Fe,_e,Ke.data):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,ue+1,Xe,Ke.width,Ke.height,0,Fe,_e,Ke.data)}}else{Ve?R&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,0,0,0,Fe,_e,ye[K]):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,0,Xe,Fe,_e,ye[K]);for(let ue=0;ue<G.length;ue++){let he=G[ue];Ve?R&&t.texSubImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,ue+1,0,0,Fe,_e,he.image[K]):t.texImage2D(n.TEXTURE_CUBE_MAP_POSITIVE_X+K,ue+1,Xe,Fe,_e,he.image[K])}}}m(_)&&g(n.TEXTURE_CUBE_MAP),X.__version=J.version,_.onUpdate&&_.onUpdate(_)}T.__version=_.version}function te(T,_,O,Y,J,X){let Me=o.convert(O.format,O.colorSpace),le=o.convert(O.type),ve=C(O.internalFormat,Me,le,O.colorSpace);if(!i.get(_).__hasExternalTextures){let ne=Math.max(1,_.width>>X),ye=Math.max(1,_.height>>X);J===n.TEXTURE_3D||J===n.TEXTURE_2D_ARRAY?t.texImage3D(J,X,ve,ne,ye,_.depth,0,Me,le,null):t.texImage2D(J,X,ve,ne,ye,0,Me,le,null)}t.bindFramebuffer(n.FRAMEBUFFER,T),et(_)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,Y,J,i.get(O).__webglTexture,0,qe(_)):(J===n.TEXTURE_2D||J>=n.TEXTURE_CUBE_MAP_POSITIVE_X&&J<=n.TEXTURE_CUBE_MAP_NEGATIVE_Z)&&n.framebufferTexture2D(n.FRAMEBUFFER,Y,J,i.get(O).__webglTexture,X),t.bindFramebuffer(n.FRAMEBUFFER,null)}function Ee(T,_,O){if(n.bindRenderbuffer(n.RENDERBUFFER,T),_.depthBuffer){let Y=_.depthTexture,J=Y&&Y.isDepthTexture?Y.type:null,X=M(_.stencilBuffer,J),Me=_.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,le=qe(_);et(_)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,le,X,_.width,_.height):O?n.renderbufferStorageMultisample(n.RENDERBUFFER,le,X,_.width,_.height):n.renderbufferStorage(n.RENDERBUFFER,X,_.width,_.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,Me,n.RENDERBUFFER,T)}else{let Y=_.textures;for(let J=0;J<Y.length;J++){let X=Y[J],Me=o.convert(X.format,X.colorSpace),le=o.convert(X.type),ve=C(X.internalFormat,Me,le,X.colorSpace),tt=qe(_);O&&et(_)===!1?n.renderbufferStorageMultisample(n.RENDERBUFFER,tt,ve,_.width,_.height):et(_)?a.renderbufferStorageMultisampleEXT(n.RENDERBUFFER,tt,ve,_.width,_.height):n.renderbufferStorage(n.RENDERBUFFER,ve,_.width,_.height)}}n.bindRenderbuffer(n.RENDERBUFFER,null)}function ge(T,_){if(_&&_.isWebGLCubeRenderTarget)throw new Error("Depth Texture with cube render targets is not supported");if(t.bindFramebuffer(n.FRAMEBUFFER,T),!(_.depthTexture&&_.depthTexture.isDepthTexture))throw new Error("renderTarget.depthTexture must be an instance of THREE.DepthTexture");(!i.get(_.depthTexture).__webglTexture||_.depthTexture.image.width!==_.width||_.depthTexture.image.height!==_.height)&&(_.depthTexture.image.width=_.width,_.depthTexture.image.height=_.height,_.depthTexture.needsUpdate=!0),$(_.depthTexture,0);let Y=i.get(_.depthTexture).__webglTexture,J=qe(_);if(_.depthTexture.format===Zo)et(_)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,n.DEPTH_ATTACHMENT,n.TEXTURE_2D,Y,0,J):n.framebufferTexture2D(n.FRAMEBUFFER,n.DEPTH_ATTACHMENT,n.TEXTURE_2D,Y,0);else if(_.depthTexture.format===is)et(_)?a.framebufferTexture2DMultisampleEXT(n.FRAMEBUFFER,n.DEPTH_STENCIL_ATTACHMENT,n.TEXTURE_2D,Y,0,J):n.framebufferTexture2D(n.FRAMEBUFFER,n.DEPTH_STENCIL_ATTACHMENT,n.TEXTURE_2D,Y,0);else throw new Error("Unknown depthTexture format")}function He(T){let _=i.get(T),O=T.isWebGLCubeRenderTarget===!0;if(_.__boundDepthTexture!==T.depthTexture){let Y=T.depthTexture;if(_.__depthDisposeCallback&&_.__depthDisposeCallback(),Y){let J=()=>{delete _.__boundDepthTexture,delete _.__depthDisposeCallback,Y.removeEventListener("dispose",J)};Y.addEventListener("dispose",J),_.__depthDisposeCallback=J}_.__boundDepthTexture=Y}if(T.depthTexture&&!_.__autoAllocateDepthBuffer){if(O)throw new Error("target.depthTexture not supported in Cube render targets");ge(_.__webglFramebuffer,T)}else if(O){_.__webglDepthbuffer=[];for(let Y=0;Y<6;Y++)if(t.bindFramebuffer(n.FRAMEBUFFER,_.__webglFramebuffer[Y]),_.__webglDepthbuffer[Y]===void 0)_.__webglDepthbuffer[Y]=n.createRenderbuffer(),Ee(_.__webglDepthbuffer[Y],T,!1);else{let J=T.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,X=_.__webglDepthbuffer[Y];n.bindRenderbuffer(n.RENDERBUFFER,X),n.framebufferRenderbuffer(n.FRAMEBUFFER,J,n.RENDERBUFFER,X)}}else if(t.bindFramebuffer(n.FRAMEBUFFER,_.__webglFramebuffer),_.__webglDepthbuffer===void 0)_.__webglDepthbuffer=n.createRenderbuffer(),Ee(_.__webglDepthbuffer,T,!1);else{let Y=T.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,J=_.__webglDepthbuffer;n.bindRenderbuffer(n.RENDERBUFFER,J),n.framebufferRenderbuffer(n.FRAMEBUFFER,Y,n.RENDERBUFFER,J)}t.bindFramebuffer(n.FRAMEBUFFER,null)}function Pe(T,_,O){let Y=i.get(T);_!==void 0&&te(Y.__webglFramebuffer,T,T.texture,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,0),O!==void 0&&He(T)}function Ye(T){let _=T.texture,O=i.get(T),Y=i.get(_);T.addEventListener("dispose",N);let J=T.textures,X=T.isWebGLCubeRenderTarget===!0,Me=J.length>1;if(Me||(Y.__webglTexture===void 0&&(Y.__webglTexture=n.createTexture()),Y.__version=_.version,s.memory.textures++),X){O.__webglFramebuffer=[];for(let le=0;le<6;le++)if(_.mipmaps&&_.mipmaps.length>0){O.__webglFramebuffer[le]=[];for(let ve=0;ve<_.mipmaps.length;ve++)O.__webglFramebuffer[le][ve]=n.createFramebuffer()}else O.__webglFramebuffer[le]=n.createFramebuffer()}else{if(_.mipmaps&&_.mipmaps.length>0){O.__webglFramebuffer=[];for(let le=0;le<_.mipmaps.length;le++)O.__webglFramebuffer[le]=n.createFramebuffer()}else O.__webglFramebuffer=n.createFramebuffer();if(Me)for(let le=0,ve=J.length;le<ve;le++){let tt=i.get(J[le]);tt.__webglTexture===void 0&&(tt.__webglTexture=n.createTexture(),s.memory.textures++)}if(T.samples>0&&et(T)===!1){O.__webglMultisampledFramebuffer=n.createFramebuffer(),O.__webglColorRenderbuffer=[],t.bindFramebuffer(n.FRAMEBUFFER,O.__webglMultisampledFramebuffer);for(let le=0;le<J.length;le++){let ve=J[le];O.__webglColorRenderbuffer[le]=n.createRenderbuffer(),n.bindRenderbuffer(n.RENDERBUFFER,O.__webglColorRenderbuffer[le]);let tt=o.convert(ve.format,ve.colorSpace),ne=o.convert(ve.type),ye=C(ve.internalFormat,tt,ne,ve.colorSpace,T.isXRRenderTarget===!0),ke=qe(T);n.renderbufferStorageMultisample(n.RENDERBUFFER,ke,ye,T.width,T.height),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+le,n.RENDERBUFFER,O.__webglColorRenderbuffer[le])}n.bindRenderbuffer(n.RENDERBUFFER,null),T.depthBuffer&&(O.__webglDepthRenderbuffer=n.createRenderbuffer(),Ee(O.__webglDepthRenderbuffer,T,!0)),t.bindFramebuffer(n.FRAMEBUFFER,null)}}if(X){t.bindTexture(n.TEXTURE_CUBE_MAP,Y.__webglTexture),be(n.TEXTURE_CUBE_MAP,_);for(let le=0;le<6;le++)if(_.mipmaps&&_.mipmaps.length>0)for(let ve=0;ve<_.mipmaps.length;ve++)te(O.__webglFramebuffer[le][ve],T,_,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+le,ve);else te(O.__webglFramebuffer[le],T,_,n.COLOR_ATTACHMENT0,n.TEXTURE_CUBE_MAP_POSITIVE_X+le,0);m(_)&&g(n.TEXTURE_CUBE_MAP),t.unbindTexture()}else if(Me){for(let le=0,ve=J.length;le<ve;le++){let tt=J[le],ne=i.get(tt);t.bindTexture(n.TEXTURE_2D,ne.__webglTexture),be(n.TEXTURE_2D,tt),te(O.__webglFramebuffer,T,tt,n.COLOR_ATTACHMENT0+le,n.TEXTURE_2D,0),m(tt)&&g(n.TEXTURE_2D)}t.unbindTexture()}else{let le=n.TEXTURE_2D;if((T.isWebGL3DRenderTarget||T.isWebGLArrayRenderTarget)&&(le=T.isWebGL3DRenderTarget?n.TEXTURE_3D:n.TEXTURE_2D_ARRAY),t.bindTexture(le,Y.__webglTexture),be(le,_),_.mipmaps&&_.mipmaps.length>0)for(let ve=0;ve<_.mipmaps.length;ve++)te(O.__webglFramebuffer[ve],T,_,n.COLOR_ATTACHMENT0,le,ve);else te(O.__webglFramebuffer,T,_,n.COLOR_ATTACHMENT0,le,0);m(_)&&g(le),t.unbindTexture()}T.depthBuffer&&He(T)}function pt(T){let _=T.textures;for(let O=0,Y=_.length;O<Y;O++){let J=_[O];if(m(J)){let X=T.isWebGLCubeRenderTarget?n.TEXTURE_CUBE_MAP:n.TEXTURE_2D,Me=i.get(J).__webglTexture;t.bindTexture(X,Me),g(X),t.unbindTexture()}}}let Ze=[],D=[];function gn(T){if(T.samples>0){if(et(T)===!1){let _=T.textures,O=T.width,Y=T.height,J=n.COLOR_BUFFER_BIT,X=T.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT,Me=i.get(T),le=_.length>1;if(le)for(let ve=0;ve<_.length;ve++)t.bindFramebuffer(n.FRAMEBUFFER,Me.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+ve,n.RENDERBUFFER,null),t.bindFramebuffer(n.FRAMEBUFFER,Me.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+ve,n.TEXTURE_2D,null,0);t.bindFramebuffer(n.READ_FRAMEBUFFER,Me.__webglMultisampledFramebuffer),t.bindFramebuffer(n.DRAW_FRAMEBUFFER,Me.__webglFramebuffer);for(let ve=0;ve<_.length;ve++){if(T.resolveDepthBuffer&&(T.depthBuffer&&(J|=n.DEPTH_BUFFER_BIT),T.stencilBuffer&&T.resolveStencilBuffer&&(J|=n.STENCIL_BUFFER_BIT)),le){n.framebufferRenderbuffer(n.READ_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.RENDERBUFFER,Me.__webglColorRenderbuffer[ve]);let tt=i.get(_[ve]).__webglTexture;n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0,n.TEXTURE_2D,tt,0)}n.blitFramebuffer(0,0,O,Y,0,0,O,Y,J,n.NEAREST),c===!0&&(Ze.length=0,D.length=0,Ze.push(n.COLOR_ATTACHMENT0+ve),T.depthBuffer&&T.resolveDepthBuffer===!1&&(Ze.push(X),D.push(X),n.invalidateFramebuffer(n.DRAW_FRAMEBUFFER,D)),n.invalidateFramebuffer(n.READ_FRAMEBUFFER,Ze))}if(t.bindFramebuffer(n.READ_FRAMEBUFFER,null),t.bindFramebuffer(n.DRAW_FRAMEBUFFER,null),le)for(let ve=0;ve<_.length;ve++){t.bindFramebuffer(n.FRAMEBUFFER,Me.__webglMultisampledFramebuffer),n.framebufferRenderbuffer(n.FRAMEBUFFER,n.COLOR_ATTACHMENT0+ve,n.RENDERBUFFER,Me.__webglColorRenderbuffer[ve]);let tt=i.get(_[ve]).__webglTexture;t.bindFramebuffer(n.FRAMEBUFFER,Me.__webglFramebuffer),n.framebufferTexture2D(n.DRAW_FRAMEBUFFER,n.COLOR_ATTACHMENT0+ve,n.TEXTURE_2D,tt,0)}t.bindFramebuffer(n.DRAW_FRAMEBUFFER,Me.__webglMultisampledFramebuffer)}else if(T.depthBuffer&&T.resolveDepthBuffer===!1&&c){let _=T.stencilBuffer?n.DEPTH_STENCIL_ATTACHMENT:n.DEPTH_ATTACHMENT;n.invalidateFramebuffer(n.DRAW_FRAMEBUFFER,[_])}}}function qe(T){return Math.min(r.maxSamples,T.samples)}function et(T){let _=i.get(T);return T.samples>0&&e.has("WEBGL_multisampled_render_to_texture")===!0&&_.__useRenderToTexture!==!1}function Oe(T){let _=s.render.frame;u.get(T)!==_&&(u.set(T,_),T.update())}function xt(T,_){let O=T.colorSpace,Y=T.format,J=T.type;return T.isCompressedTexture===!0||T.isVideoTexture===!0||O!==ar&&O!==er&&(lt.getTransfer(O)===St?(Y!==Kn||J!==Fi)&&console.warn("THREE.WebGLTextures: sRGB encoded textures have to use RGBAFormat and UnsignedByteType."):console.error("THREE.WebGLTextures: Unsupported texture color space:",O)),_}function Ue(T){return typeof HTMLImageElement<"u"&&T instanceof HTMLImageElement?(l.width=T.naturalWidth||T.width,l.height=T.naturalHeight||T.height):typeof VideoFrame<"u"&&T instanceof VideoFrame?(l.width=T.displayWidth,l.height=T.displayHeight):(l.width=T.width,l.height=T.height),l}this.allocateTextureUnit=W,this.resetTextureUnits=S,this.setTexture2D=$,this.setTexture2DArray=ee,this.setTexture3D=V,this.setTextureCube=ie,this.rebindTextures=Pe,this.setupRenderTarget=Ye,this.updateRenderTargetMipmap=pt,this.updateMultisampleRenderTarget=gn,this.setupDepthRenderbuffer=He,this.setupFrameBufferTexture=te,this.useMultisampledRTT=et}function I1(n,e){function t(i,r=er){let o,s=lt.getTransfer(r);if(i===Fi)return n.UNSIGNED_BYTE;if(i===am)return n.UNSIGNED_SHORT_4_4_4_4;if(i===cm)return n.UNSIGNED_SHORT_5_5_5_1;if(i===j0)return n.UNSIGNED_INT_5_9_9_9_REV;if(i===z0)return n.BYTE;if(i===G0)return n.SHORT;if(i===ia)return n.UNSIGNED_SHORT;if(i===sm)return n.INT;if(i===Wr)return n.UNSIGNED_INT;if(i===Li)return n.FLOAT;if(i===la)return n.HALF_FLOAT;if(i===W0)return n.ALPHA;if(i===$0)return n.RGB;if(i===Kn)return n.RGBA;if(i===q0)return n.LUMINANCE;if(i===X0)return n.LUMINANCE_ALPHA;if(i===Zo)return n.DEPTH_COMPONENT;if(i===is)return n.DEPTH_STENCIL;if(i===Y0)return n.RED;if(i===lm)return n.RED_INTEGER;if(i===Z0)return n.RG;if(i===um)return n.RG_INTEGER;if(i===dm)return n.RGBA_INTEGER;if(i===El||i===Sl||i===bl||i===Ml)if(s===St)if(o=e.get("WEBGL_compressed_texture_s3tc_srgb"),o!==null){if(i===El)return o.COMPRESSED_SRGB_S3TC_DXT1_EXT;if(i===Sl)return o.COMPRESSED_SRGB_ALPHA_S3TC_DXT1_EXT;if(i===bl)return o.COMPRESSED_SRGB_ALPHA_S3TC_DXT3_EXT;if(i===Ml)return o.COMPRESSED_SRGB_ALPHA_S3TC_DXT5_EXT}else return null;else if(o=e.get("WEBGL_compressed_texture_s3tc"),o!==null){if(i===El)return o.COMPRESSED_RGB_S3TC_DXT1_EXT;if(i===Sl)return o.COMPRESSED_RGBA_S3TC_DXT1_EXT;if(i===bl)return o.COMPRESSED_RGBA_S3TC_DXT3_EXT;if(i===Ml)return o.COMPRESSED_RGBA_S3TC_DXT5_EXT}else return null;if(i===np||i===ip||i===rp||i===op)if(o=e.get("WEBGL_compressed_texture_pvrtc"),o!==null){if(i===np)return o.COMPRESSED_RGB_PVRTC_4BPPV1_IMG;if(i===ip)return o.COMPRESSED_RGB_PVRTC_2BPPV1_IMG;if(i===rp)return o.COMPRESSED_RGBA_PVRTC_4BPPV1_IMG;if(i===op)return o.COMPRESSED_RGBA_PVRTC_2BPPV1_IMG}else return null;if(i===sp||i===ap||i===cp)if(o=e.get("WEBGL_compressed_texture_etc"),o!==null){if(i===sp||i===ap)return s===St?o.COMPRESSED_SRGB8_ETC2:o.COMPRESSED_RGB8_ETC2;if(i===cp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ETC2_EAC:o.COMPRESSED_RGBA8_ETC2_EAC}else return null;if(i===lp||i===up||i===dp||i===fp||i===hp||i===pp||i===mp||i===gp||i===vp||i===yp||i===_p||i===xp||i===Ep||i===Sp)if(o=e.get("WEBGL_compressed_texture_astc"),o!==null){if(i===lp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_4x4_KHR:o.COMPRESSED_RGBA_ASTC_4x4_KHR;if(i===up)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_5x4_KHR:o.COMPRESSED_RGBA_ASTC_5x4_KHR;if(i===dp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_5x5_KHR:o.COMPRESSED_RGBA_ASTC_5x5_KHR;if(i===fp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_6x5_KHR:o.COMPRESSED_RGBA_ASTC_6x5_KHR;if(i===hp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_6x6_KHR:o.COMPRESSED_RGBA_ASTC_6x6_KHR;if(i===pp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_8x5_KHR:o.COMPRESSED_RGBA_ASTC_8x5_KHR;if(i===mp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_8x6_KHR:o.COMPRESSED_RGBA_ASTC_8x6_KHR;if(i===gp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_8x8_KHR:o.COMPRESSED_RGBA_ASTC_8x8_KHR;if(i===vp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_10x5_KHR:o.COMPRESSED_RGBA_ASTC_10x5_KHR;if(i===yp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_10x6_KHR:o.COMPRESSED_RGBA_ASTC_10x6_KHR;if(i===_p)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_10x8_KHR:o.COMPRESSED_RGBA_ASTC_10x8_KHR;if(i===xp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_10x10_KHR:o.COMPRESSED_RGBA_ASTC_10x10_KHR;if(i===Ep)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_12x10_KHR:o.COMPRESSED_RGBA_ASTC_12x10_KHR;if(i===Sp)return s===St?o.COMPRESSED_SRGB8_ALPHA8_ASTC_12x12_KHR:o.COMPRESSED_RGBA_ASTC_12x12_KHR}else return null;if(i===wl||i===bp||i===Mp)if(o=e.get("EXT_texture_compression_bptc"),o!==null){if(i===wl)return s===St?o.COMPRESSED_SRGB_ALPHA_BPTC_UNORM_EXT:o.COMPRESSED_RGBA_BPTC_UNORM_EXT;if(i===bp)return o.COMPRESSED_RGB_BPTC_SIGNED_FLOAT_EXT;if(i===Mp)return o.COMPRESSED_RGB_BPTC_UNSIGNED_FLOAT_EXT}else return null;if(i===K0||i===wp||i===Tp||i===Cp)if(o=e.get("EXT_texture_compression_rgtc"),o!==null){if(i===wl)return o.COMPRESSED_RED_RGTC1_EXT;if(i===wp)return o.COMPRESSED_SIGNED_RED_RGTC1_EXT;if(i===Tp)return o.COMPRESSED_RED_GREEN_RGTC2_EXT;if(i===Cp)return o.COMPRESSED_SIGNED_RED_GREEN_RGTC2_EXT}else return null;return i===ns?n.UNSIGNED_INT_24_8:n[i]!==void 0?n[i]:null}return{convert:t}}var Gp=class extends nn{constructor(e=[]){super(),this.isArrayCamera=!0,this.cameras=e}},tr=class extends pn{constructor(){super(),this.isGroup=!0,this.type="Group"}},A1={type:"move"},na=class{constructor(){this._targetRay=null,this._grip=null,this._hand=null}getHandSpace(){return this._hand===null&&(this._hand=new tr,this._hand.matrixAutoUpdate=!1,this._hand.visible=!1,this._hand.joints={},this._hand.inputState={pinching:!1}),this._hand}getTargetRaySpace(){return this._targetRay===null&&(this._targetRay=new tr,this._targetRay.matrixAutoUpdate=!1,this._targetRay.visible=!1,this._targetRay.hasLinearVelocity=!1,this._targetRay.linearVelocity=new k,this._targetRay.hasAngularVelocity=!1,this._targetRay.angularVelocity=new k),this._targetRay}getGripSpace(){return this._grip===null&&(this._grip=new tr,this._grip.matrixAutoUpdate=!1,this._grip.visible=!1,this._grip.hasLinearVelocity=!1,this._grip.linearVelocity=new k,this._grip.hasAngularVelocity=!1,this._grip.angularVelocity=new k),this._grip}dispatchEvent(e){return this._targetRay!==null&&this._targetRay.dispatchEvent(e),this._grip!==null&&this._grip.dispatchEvent(e),this._hand!==null&&this._hand.dispatchEvent(e),this}connect(e){if(e&&e.hand){let t=this._hand;if(t)for(let i of e.hand.values())this._getHandJoint(t,i)}return this.dispatchEvent({type:"connected",data:e}),this}disconnect(e){return this.dispatchEvent({type:"disconnected",data:e}),this._targetRay!==null&&(this._targetRay.visible=!1),this._grip!==null&&(this._grip.visible=!1),this._hand!==null&&(this._hand.visible=!1),this}update(e,t,i){let r=null,o=null,s=null,a=this._targetRay,c=this._grip,l=this._hand;if(e&&t.session.visibilityState!=="visible-blurred"){if(l&&e.hand){s=!0;for(let E of e.hand.values()){let m=t.getJointPose(E,i),g=this._getHandJoint(l,E);m!==null&&(g.matrix.fromArray(m.transform.matrix),g.matrix.decompose(g.position,g.rotation,g.scale),g.matrixWorldNeedsUpdate=!0,g.jointRadius=m.radius),g.visible=m!==null}let u=l.joints["index-finger-tip"],f=l.joints["thumb-tip"],h=u.position.distanceTo(f.position),p=.02,v=.005;l.inputState.pinching&&h>p+v?(l.inputState.pinching=!1,this.dispatchEvent({type:"pinchend",handedness:e.handedness,target:this})):!l.inputState.pinching&&h<=p-v&&(l.inputState.pinching=!0,this.dispatchEvent({type:"pinchstart",handedness:e.handedness,target:this}))}else c!==null&&e.gripSpace&&(o=t.getPose(e.gripSpace,i),o!==null&&(c.matrix.fromArray(o.transform.matrix),c.matrix.decompose(c.position,c.rotation,c.scale),c.matrixWorldNeedsUpdate=!0,o.linearVelocity?(c.hasLinearVelocity=!0,c.linearVelocity.copy(o.linearVelocity)):c.hasLinearVelocity=!1,o.angularVelocity?(c.hasAngularVelocity=!0,c.angularVelocity.copy(o.angularVelocity)):c.hasAngularVelocity=!1));a!==null&&(r=t.getPose(e.targetRaySpace,i),r===null&&o!==null&&(r=o),r!==null&&(a.matrix.fromArray(r.transform.matrix),a.matrix.decompose(a.position,a.rotation,a.scale),a.matrixWorldNeedsUpdate=!0,r.linearVelocity?(a.hasLinearVelocity=!0,a.linearVelocity.copy(r.linearVelocity)):a.hasLinearVelocity=!1,r.angularVelocity?(a.hasAngularVelocity=!0,a.angularVelocity.copy(r.angularVelocity)):a.hasAngularVelocity=!1,this.dispatchEvent(A1)))}return a!==null&&(a.visible=r!==null),c!==null&&(c.visible=o!==null),l!==null&&(l.visible=s!==null),this}_getHandJoint(e,t){if(e.joints[t.jointName]===void 0){let i=new tr;i.matrixAutoUpdate=!1,i.visible=!1,e.joints[t.jointName]=i,e.add(i)}return e.joints[t.jointName]}},D1=`
void main() {

	gl_Position = vec4( position, 1.0 );

}`,R1=`
uniform sampler2DArray depthColor;
uniform float depthWidth;
uniform float depthHeight;

void main() {

	vec2 coord = vec2( gl_FragCoord.x / depthWidth, gl_FragCoord.y / depthHeight );

	if ( coord.x >= 1.0 ) {

		gl_FragDepth = texture( depthColor, vec3( coord.x - 1.0, coord.y, 1 ) ).r;

	} else {

		gl_FragDepth = texture( depthColor, vec3( coord.x, coord.y, 0 ) ).r;

	}

}`,jp=class{constructor(){this.texture=null,this.mesh=null,this.depthNear=0,this.depthFar=0}init(e,t,i){if(this.texture===null){let r=new Cn,o=e.properties.get(r);o.__webglTexture=t.texture,(t.depthNear!=i.depthNear||t.depthFar!=i.depthFar)&&(this.depthNear=t.depthNear,this.depthFar=t.depthFar),this.texture=r}}getMesh(e){if(this.texture!==null&&this.mesh===null){let t=e.cameras[0].viewport,i=new ui({vertexShader:D1,fragmentShader:R1,uniforms:{depthColor:{value:this.texture},depthWidth:{value:t.z},depthHeight:{value:t.w}}});this.mesh=new dn(new Hl(20,20),i)}return this.mesh}reset(){this.texture=null,this.mesh=null}getDepthTexture(){return this.texture}},Wp=class extends or{constructor(e,t){super();let i=this,r=null,o=1,s=null,a="local-floor",c=1,l=null,u=null,f=null,h=null,p=null,v=null,E=new jp,m=t.getContextAttributes(),g=null,C=null,M=[],I=[],B=new nt,N=null,A=new nn;A.layers.enable(1),A.viewport=new At;let H=new nn;H.layers.enable(2),H.viewport=new At;let se=[A,H],y=new Gp;y.layers.enable(1),y.layers.enable(2);let S=null,W=null;this.cameraAutoUpdate=!0,this.enabled=!1,this.isPresenting=!1,this.getController=function(q){let te=M[q];return te===void 0&&(te=new na,M[q]=te),te.getTargetRaySpace()},this.getControllerGrip=function(q){let te=M[q];return te===void 0&&(te=new na,M[q]=te),te.getGripSpace()},this.getHand=function(q){let te=M[q];return te===void 0&&(te=new na,M[q]=te),te.getHandSpace()};function z(q){let te=I.indexOf(q.inputSource);if(te===-1)return;let Ee=M[te];Ee!==void 0&&(Ee.update(q.inputSource,q.frame,l||s),Ee.dispatchEvent({type:q.type,data:q.inputSource}))}function $(){r.removeEventListener("select",z),r.removeEventListener("selectstart",z),r.removeEventListener("selectend",z),r.removeEventListener("squeeze",z),r.removeEventListener("squeezestart",z),r.removeEventListener("squeezeend",z),r.removeEventListener("end",$),r.removeEventListener("inputsourceschange",ee);for(let q=0;q<M.length;q++){let te=I[q];te!==null&&(I[q]=null,M[q].disconnect(te))}S=null,W=null,E.reset(),e.setRenderTarget(g),p=null,h=null,f=null,r=null,C=null,ut.stop(),i.isPresenting=!1,e.setPixelRatio(N),e.setSize(B.width,B.height,!1),i.dispatchEvent({type:"sessionend"})}this.setFramebufferScaleFactor=function(q){o=q,i.isPresenting===!0&&console.warn("THREE.WebXRManager: Cannot change framebuffer scale while presenting.")},this.setReferenceSpaceType=function(q){a=q,i.isPresenting===!0&&console.warn("THREE.WebXRManager: Cannot change reference space type while presenting.")},this.getReferenceSpace=function(){return l||s},this.setReferenceSpace=function(q){l=q},this.getBaseLayer=function(){return h!==null?h:p},this.getBinding=function(){return f},this.getFrame=function(){return v},this.getSession=function(){return r},this.setSession=async function(q){if(r=q,r!==null){if(g=e.getRenderTarget(),r.addEventListener("select",z),r.addEventListener("selectstart",z),r.addEventListener("selectend",z),r.addEventListener("squeeze",z),r.addEventListener("squeezestart",z),r.addEventListener("squeezeend",z),r.addEventListener("end",$),r.addEventListener("inputsourceschange",ee),m.xrCompatible!==!0&&await t.makeXRCompatible(),N=e.getPixelRatio(),e.getSize(B),r.renderState.layers===void 0){let te={antialias:m.antialias,alpha:!0,depth:m.depth,stencil:m.stencil,framebufferScaleFactor:o};p=new XRWebGLLayer(r,t,te),r.updateRenderState({baseLayer:p}),e.setPixelRatio(1),e.setSize(p.framebufferWidth,p.framebufferHeight,!1),C=new Ui(p.framebufferWidth,p.framebufferHeight,{format:Kn,type:Fi,colorSpace:e.outputColorSpace,stencilBuffer:m.stencil})}else{let te=null,Ee=null,ge=null;m.depth&&(ge=m.stencil?t.DEPTH24_STENCIL8:t.DEPTH_COMPONENT24,te=m.stencil?is:Zo,Ee=m.stencil?ns:Wr);let He={colorFormat:t.RGBA8,depthFormat:ge,scaleFactor:o};f=new XRWebGLBinding(r,t),h=f.createProjectionLayer(He),r.updateRenderState({layers:[h]}),e.setPixelRatio(1),e.setSize(h.textureWidth,h.textureHeight,!1),C=new Ui(h.textureWidth,h.textureHeight,{format:Kn,type:Fi,depthTexture:new Gl(h.textureWidth,h.textureHeight,Ee,void 0,void 0,void 0,void 0,void 0,void 0,te),stencilBuffer:m.stencil,colorSpace:e.outputColorSpace,samples:m.antialias?4:0,resolveDepthBuffer:h.ignoreDepthValues===!1})}C.isXRRenderTarget=!0,this.setFoveation(c),l=null,s=await r.requestReferenceSpace(a),ut.setContext(r),ut.start(),i.isPresenting=!0,i.dispatchEvent({type:"sessionstart"})}},this.getEnvironmentBlendMode=function(){if(r!==null)return r.environmentBlendMode},this.getDepthTexture=function(){return E.getDepthTexture()};function ee(q){for(let te=0;te<q.removed.length;te++){let Ee=q.removed[te],ge=I.indexOf(Ee);ge>=0&&(I[ge]=null,M[ge].disconnect(Ee))}for(let te=0;te<q.added.length;te++){let Ee=q.added[te],ge=I.indexOf(Ee);if(ge===-1){for(let Pe=0;Pe<M.length;Pe++)if(Pe>=I.length){I.push(Ee),ge=Pe;break}else if(I[Pe]===null){I[Pe]=Ee,ge=Pe;break}if(ge===-1)break}let He=M[ge];He&&He.connect(Ee)}}let V=new k,ie=new k;function j(q,te,Ee){V.setFromMatrixPosition(te.matrixWorld),ie.setFromMatrixPosition(Ee.matrixWorld);let ge=V.distanceTo(ie),He=te.projectionMatrix.elements,Pe=Ee.projectionMatrix.elements,Ye=He[14]/(He[10]-1),pt=He[14]/(He[10]+1),Ze=(He[9]+1)/He[5],D=(He[9]-1)/He[5],gn=(He[8]-1)/He[0],qe=(Pe[8]+1)/Pe[0],et=Ye*gn,Oe=Ye*qe,xt=ge/(-gn+qe),Ue=xt*-gn;if(te.matrixWorld.decompose(q.position,q.quaternion,q.scale),q.translateX(Ue),q.translateZ(xt),q.matrixWorld.compose(q.position,q.quaternion,q.scale),q.matrixWorldInverse.copy(q.matrixWorld).invert(),He[10]===-1)q.projectionMatrix.copy(te.projectionMatrix),q.projectionMatrixInverse.copy(te.projectionMatrixInverse);else{let T=Ye+xt,_=pt+xt,O=et-Ue,Y=Oe+(ge-Ue),J=Ze*pt/_*T,X=D*pt/_*T;q.projectionMatrix.makePerspective(O,Y,J,X,T,_),q.projectionMatrixInverse.copy(q.projectionMatrix).invert()}}function pe(q,te){te===null?q.matrixWorld.copy(q.matrix):q.matrixWorld.multiplyMatrices(te.matrixWorld,q.matrix),q.matrixWorldInverse.copy(q.matrixWorld).invert()}this.updateCamera=function(q){if(r===null)return;let te=q.near,Ee=q.far;E.texture!==null&&(E.depthNear>0&&(te=E.depthNear),E.depthFar>0&&(Ee=E.depthFar)),y.near=H.near=A.near=te,y.far=H.far=A.far=Ee,(S!==y.near||W!==y.far)&&(r.updateRenderState({depthNear:y.near,depthFar:y.far}),S=y.near,W=y.far);let ge=q.parent,He=y.cameras;pe(y,ge);for(let Pe=0;Pe<He.length;Pe++)pe(He[Pe],ge);He.length===2?j(y,A,H):y.projectionMatrix.copy(A.projectionMatrix),me(q,y,ge)};function me(q,te,Ee){Ee===null?q.matrix.copy(te.matrixWorld):(q.matrix.copy(Ee.matrixWorld),q.matrix.invert(),q.matrix.multiply(te.matrixWorld)),q.matrix.decompose(q.position,q.quaternion,q.scale),q.updateMatrixWorld(!0),q.projectionMatrix.copy(te.projectionMatrix),q.projectionMatrixInverse.copy(te.projectionMatrixInverse),q.isPerspectiveCamera&&(q.fov=Ap*2*Math.atan(1/q.projectionMatrix.elements[5]),q.zoom=1)}this.getCamera=function(){return y},this.getFoveation=function(){if(!(h===null&&p===null))return c},this.setFoveation=function(q){c=q,h!==null&&(h.fixedFoveation=q),p!==null&&p.fixedFoveation!==void 0&&(p.fixedFoveation=q)},this.hasDepthSensing=function(){return E.texture!==null},this.getDepthSensingMesh=function(){return E.getMesh(y)};let be=null;function it(q,te){if(u=te.getViewerPose(l||s),v=te,u!==null){let Ee=u.views;p!==null&&(e.setRenderTargetFramebuffer(C,p.framebuffer),e.setRenderTarget(C));let ge=!1;Ee.length!==y.cameras.length&&(y.cameras.length=0,ge=!0);for(let Pe=0;Pe<Ee.length;Pe++){let Ye=Ee[Pe],pt=null;if(p!==null)pt=p.getViewport(Ye);else{let D=f.getViewSubImage(h,Ye);pt=D.viewport,Pe===0&&(e.setRenderTargetTextures(C,D.colorTexture,h.ignoreDepthValues?void 0:D.depthStencilTexture),e.setRenderTarget(C))}let Ze=se[Pe];Ze===void 0&&(Ze=new nn,Ze.layers.enable(Pe),Ze.viewport=new At,se[Pe]=Ze),Ze.matrix.fromArray(Ye.transform.matrix),Ze.matrix.decompose(Ze.position,Ze.quaternion,Ze.scale),Ze.projectionMatrix.fromArray(Ye.projectionMatrix),Ze.projectionMatrixInverse.copy(Ze.projectionMatrix).invert(),Ze.viewport.set(pt.x,pt.y,pt.width,pt.height),Pe===0&&(y.matrix.copy(Ze.matrix),y.matrix.decompose(y.position,y.quaternion,y.scale)),ge===!0&&y.cameras.push(Ze)}let He=r.enabledFeatures;if(He&&He.includes("depth-sensing")){let Pe=f.getDepthInformation(Ee[0]);Pe&&Pe.isValid&&Pe.texture&&E.init(e,Pe,r.renderState)}}for(let Ee=0;Ee<M.length;Ee++){let ge=I[Ee],He=M[Ee];ge!==null&&He!==void 0&&He.update(ge,te,l||s)}be&&be(q,te),te.detectedPlanes&&i.dispatchEvent({type:"planesdetected",data:te}),v=null}let ut=new ix;ut.setAnimationLoop(it),this.setAnimationLoop=function(q){be=q},this.dispose=function(){}}},Ur=new li,N1=new Dt;function P1(n,e){function t(m,g){m.matrixAutoUpdate===!0&&m.updateMatrix(),g.value.copy(m.matrix)}function i(m,g){g.color.getRGB(m.fogColor.value,nx(n)),g.isFog?(m.fogNear.value=g.near,m.fogFar.value=g.far):g.isFogExp2&&(m.fogDensity.value=g.density)}function r(m,g,C,M,I){g.isMeshBasicMaterial||g.isMeshLambertMaterial?o(m,g):g.isMeshToonMaterial?(o(m,g),f(m,g)):g.isMeshPhongMaterial?(o(m,g),u(m,g)):g.isMeshStandardMaterial?(o(m,g),h(m,g),g.isMeshPhysicalMaterial&&p(m,g,I)):g.isMeshMatcapMaterial?(o(m,g),v(m,g)):g.isMeshDepthMaterial?o(m,g):g.isMeshDistanceMaterial?(o(m,g),E(m,g)):g.isMeshNormalMaterial?o(m,g):g.isLineBasicMaterial?(s(m,g),g.isLineDashedMaterial&&a(m,g)):g.isPointsMaterial?c(m,g,C,M):g.isSpriteMaterial?l(m,g):g.isShadowMaterial?(m.color.value.copy(g.color),m.opacity.value=g.opacity):g.isShaderMaterial&&(g.uniformsNeedUpdate=!1)}function o(m,g){m.opacity.value=g.opacity,g.color&&m.diffuse.value.copy(g.color),g.emissive&&m.emissive.value.copy(g.emissive).multiplyScalar(g.emissiveIntensity),g.map&&(m.map.value=g.map,t(g.map,m.mapTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,t(g.alphaMap,m.alphaMapTransform)),g.bumpMap&&(m.bumpMap.value=g.bumpMap,t(g.bumpMap,m.bumpMapTransform),m.bumpScale.value=g.bumpScale,g.side===fn&&(m.bumpScale.value*=-1)),g.normalMap&&(m.normalMap.value=g.normalMap,t(g.normalMap,m.normalMapTransform),m.normalScale.value.copy(g.normalScale),g.side===fn&&m.normalScale.value.negate()),g.displacementMap&&(m.displacementMap.value=g.displacementMap,t(g.displacementMap,m.displacementMapTransform),m.displacementScale.value=g.displacementScale,m.displacementBias.value=g.displacementBias),g.emissiveMap&&(m.emissiveMap.value=g.emissiveMap,t(g.emissiveMap,m.emissiveMapTransform)),g.specularMap&&(m.specularMap.value=g.specularMap,t(g.specularMap,m.specularMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest);let C=e.get(g),M=C.envMap,I=C.envMapRotation;M&&(m.envMap.value=M,Ur.copy(I),Ur.x*=-1,Ur.y*=-1,Ur.z*=-1,M.isCubeTexture&&M.isRenderTargetTexture===!1&&(Ur.y*=-1,Ur.z*=-1),m.envMapRotation.value.setFromMatrix4(N1.makeRotationFromEuler(Ur)),m.flipEnvMap.value=M.isCubeTexture&&M.isRenderTargetTexture===!1?-1:1,m.reflectivity.value=g.reflectivity,m.ior.value=g.ior,m.refractionRatio.value=g.refractionRatio),g.lightMap&&(m.lightMap.value=g.lightMap,m.lightMapIntensity.value=g.lightMapIntensity,t(g.lightMap,m.lightMapTransform)),g.aoMap&&(m.aoMap.value=g.aoMap,m.aoMapIntensity.value=g.aoMapIntensity,t(g.aoMap,m.aoMapTransform))}function s(m,g){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,g.map&&(m.map.value=g.map,t(g.map,m.mapTransform))}function a(m,g){m.dashSize.value=g.dashSize,m.totalSize.value=g.dashSize+g.gapSize,m.scale.value=g.scale}function c(m,g,C,M){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,m.size.value=g.size*C,m.scale.value=M*.5,g.map&&(m.map.value=g.map,t(g.map,m.uvTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,t(g.alphaMap,m.alphaMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest)}function l(m,g){m.diffuse.value.copy(g.color),m.opacity.value=g.opacity,m.rotation.value=g.rotation,g.map&&(m.map.value=g.map,t(g.map,m.mapTransform)),g.alphaMap&&(m.alphaMap.value=g.alphaMap,t(g.alphaMap,m.alphaMapTransform)),g.alphaTest>0&&(m.alphaTest.value=g.alphaTest)}function u(m,g){m.specular.value.copy(g.specular),m.shininess.value=Math.max(g.shininess,1e-4)}function f(m,g){g.gradientMap&&(m.gradientMap.value=g.gradientMap)}function h(m,g){m.metalness.value=g.metalness,g.metalnessMap&&(m.metalnessMap.value=g.metalnessMap,t(g.metalnessMap,m.metalnessMapTransform)),m.roughness.value=g.roughness,g.roughnessMap&&(m.roughnessMap.value=g.roughnessMap,t(g.roughnessMap,m.roughnessMapTransform)),g.envMap&&(m.envMapIntensity.value=g.envMapIntensity)}function p(m,g,C){m.ior.value=g.ior,g.sheen>0&&(m.sheenColor.value.copy(g.sheenColor).multiplyScalar(g.sheen),m.sheenRoughness.value=g.sheenRoughness,g.sheenColorMap&&(m.sheenColorMap.value=g.sheenColorMap,t(g.sheenColorMap,m.sheenColorMapTransform)),g.sheenRoughnessMap&&(m.sheenRoughnessMap.value=g.sheenRoughnessMap,t(g.sheenRoughnessMap,m.sheenRoughnessMapTransform))),g.clearcoat>0&&(m.clearcoat.value=g.clearcoat,m.clearcoatRoughness.value=g.clearcoatRoughness,g.clearcoatMap&&(m.clearcoatMap.value=g.clearcoatMap,t(g.clearcoatMap,m.clearcoatMapTransform)),g.clearcoatRoughnessMap&&(m.clearcoatRoughnessMap.value=g.clearcoatRoughnessMap,t(g.clearcoatRoughnessMap,m.clearcoatRoughnessMapTransform)),g.clearcoatNormalMap&&(m.clearcoatNormalMap.value=g.clearcoatNormalMap,t(g.clearcoatNormalMap,m.clearcoatNormalMapTransform),m.clearcoatNormalScale.value.copy(g.clearcoatNormalScale),g.side===fn&&m.clearcoatNormalScale.value.negate())),g.dispersion>0&&(m.dispersion.value=g.dispersion),g.iridescence>0&&(m.iridescence.value=g.iridescence,m.iridescenceIOR.value=g.iridescenceIOR,m.iridescenceThicknessMinimum.value=g.iridescenceThicknessRange[0],m.iridescenceThicknessMaximum.value=g.iridescenceThicknessRange[1],g.iridescenceMap&&(m.iridescenceMap.value=g.iridescenceMap,t(g.iridescenceMap,m.iridescenceMapTransform)),g.iridescenceThicknessMap&&(m.iridescenceThicknessMap.value=g.iridescenceThicknessMap,t(g.iridescenceThicknessMap,m.iridescenceThicknessMapTransform))),g.transmission>0&&(m.transmission.value=g.transmission,m.transmissionSamplerMap.value=C.texture,m.transmissionSamplerSize.value.set(C.width,C.height),g.transmissionMap&&(m.transmissionMap.value=g.transmissionMap,t(g.transmissionMap,m.transmissionMapTransform)),m.thickness.value=g.thickness,g.thicknessMap&&(m.thicknessMap.value=g.thicknessMap,t(g.thicknessMap,m.thicknessMapTransform)),m.attenuationDistance.value=g.attenuationDistance,m.attenuationColor.value.copy(g.attenuationColor)),g.anisotropy>0&&(m.anisotropyVector.value.set(g.anisotropy*Math.cos(g.anisotropyRotation),g.anisotropy*Math.sin(g.anisotropyRotation)),g.anisotropyMap&&(m.anisotropyMap.value=g.anisotropyMap,t(g.anisotropyMap,m.anisotropyMapTransform))),m.specularIntensity.value=g.specularIntensity,m.specularColor.value.copy(g.specularColor),g.specularColorMap&&(m.specularColorMap.value=g.specularColorMap,t(g.specularColorMap,m.specularColorMapTransform)),g.specularIntensityMap&&(m.specularIntensityMap.value=g.specularIntensityMap,t(g.specularIntensityMap,m.specularIntensityMapTransform))}function v(m,g){g.matcap&&(m.matcap.value=g.matcap)}function E(m,g){let C=e.get(g).light;m.referencePosition.value.setFromMatrixPosition(C.matrixWorld),m.nearDistance.value=C.shadow.camera.near,m.farDistance.value=C.shadow.camera.far}return{refreshFogUniforms:i,refreshMaterialUniforms:r}}function L1(n,e,t,i){let r={},o={},s=[],a=n.getParameter(n.MAX_UNIFORM_BUFFER_BINDINGS);function c(C,M){let I=M.program;i.uniformBlockBinding(C,I)}function l(C,M){let I=r[C.id];I===void 0&&(v(C),I=u(C),r[C.id]=I,C.addEventListener("dispose",m));let B=M.program;i.updateUBOMapping(C,B);let N=e.render.frame;o[C.id]!==N&&(h(C),o[C.id]=N)}function u(C){let M=f();C.__bindingPointIndex=M;let I=n.createBuffer(),B=C.__size,N=C.usage;return n.bindBuffer(n.UNIFORM_BUFFER,I),n.bufferData(n.UNIFORM_BUFFER,B,N),n.bindBuffer(n.UNIFORM_BUFFER,null),n.bindBufferBase(n.UNIFORM_BUFFER,M,I),I}function f(){for(let C=0;C<a;C++)if(s.indexOf(C)===-1)return s.push(C),C;return console.error("THREE.WebGLRenderer: Maximum number of simultaneously usable uniforms groups reached."),0}function h(C){let M=r[C.id],I=C.uniforms,B=C.__cache;n.bindBuffer(n.UNIFORM_BUFFER,M);for(let N=0,A=I.length;N<A;N++){let H=Array.isArray(I[N])?I[N]:[I[N]];for(let se=0,y=H.length;se<y;se++){let S=H[se];if(p(S,N,se,B)===!0){let W=S.__offset,z=Array.isArray(S.value)?S.value:[S.value],$=0;for(let ee=0;ee<z.length;ee++){let V=z[ee],ie=E(V);typeof V=="number"||typeof V=="boolean"?(S.__data[0]=V,n.bufferSubData(n.UNIFORM_BUFFER,W+$,S.__data)):V.isMatrix3?(S.__data[0]=V.elements[0],S.__data[1]=V.elements[1],S.__data[2]=V.elements[2],S.__data[3]=0,S.__data[4]=V.elements[3],S.__data[5]=V.elements[4],S.__data[6]=V.elements[5],S.__data[7]=0,S.__data[8]=V.elements[6],S.__data[9]=V.elements[7],S.__data[10]=V.elements[8],S.__data[11]=0):(V.toArray(S.__data,$),$+=ie.storage/Float32Array.BYTES_PER_ELEMENT)}n.bufferSubData(n.UNIFORM_BUFFER,W,S.__data)}}}n.bindBuffer(n.UNIFORM_BUFFER,null)}function p(C,M,I,B){let N=C.value,A=M+"_"+I;if(B[A]===void 0)return typeof N=="number"||typeof N=="boolean"?B[A]=N:B[A]=N.clone(),!0;{let H=B[A];if(typeof N=="number"||typeof N=="boolean"){if(H!==N)return B[A]=N,!0}else if(H.equals(N)===!1)return H.copy(N),!0}return!1}function v(C){let M=C.uniforms,I=0,B=16;for(let A=0,H=M.length;A<H;A++){let se=Array.isArray(M[A])?M[A]:[M[A]];for(let y=0,S=se.length;y<S;y++){let W=se[y],z=Array.isArray(W.value)?W.value:[W.value];for(let $=0,ee=z.length;$<ee;$++){let V=z[$],ie=E(V),j=I%B,pe=j%ie.boundary,me=j+pe;I+=pe,me!==0&&B-me<ie.storage&&(I+=B-me),W.__data=new Float32Array(ie.storage/Float32Array.BYTES_PER_ELEMENT),W.__offset=I,I+=ie.storage}}}let N=I%B;return N>0&&(I+=B-N),C.__size=I,C.__cache={},this}function E(C){let M={boundary:0,storage:0};return typeof C=="number"||typeof C=="boolean"?(M.boundary=4,M.storage=4):C.isVector2?(M.boundary=8,M.storage=8):C.isVector3||C.isColor?(M.boundary=16,M.storage=12):C.isVector4?(M.boundary=16,M.storage=16):C.isMatrix3?(M.boundary=48,M.storage=48):C.isMatrix4?(M.boundary=64,M.storage=64):C.isTexture?console.warn("THREE.WebGLRenderer: Texture samplers can not be part of an uniforms group."):console.warn("THREE.WebGLRenderer: Unsupported uniform value type.",C),M}function m(C){let M=C.target;M.removeEventListener("dispose",m);let I=s.indexOf(M.__bindingPointIndex);s.splice(I,1),n.deleteBuffer(r[M.id]),delete r[M.id],delete o[M.id]}function g(){for(let C in r)n.deleteBuffer(r[C]);s=[],r={},o={}}return{bind:c,update:l,dispose:g}}var jl=class{constructor(e={}){let{canvas:t=FT(),context:i=null,depth:r=!0,stencil:o=!1,alpha:s=!1,antialias:a=!1,premultipliedAlpha:c=!0,preserveDrawingBuffer:l=!1,powerPreference:u="default",failIfMajorPerformanceCaveat:f=!1}=e;this.isWebGLRenderer=!0;let h;if(i!==null){if(typeof WebGLRenderingContext<"u"&&i instanceof WebGLRenderingContext)throw new Error("THREE.WebGLRenderer: WebGL 1 is not supported since r163.");h=i.getContextAttributes().alpha}else h=s;let p=new Uint32Array(4),v=new Int32Array(4),E=null,m=null,g=[],C=[];this.domElement=t,this.debug={checkShaderErrors:!0,onShaderError:null},this.autoClear=!0,this.autoClearColor=!0,this.autoClearDepth=!0,this.autoClearStencil=!0,this.sortObjects=!0,this.clippingPlanes=[],this.localClippingEnabled=!1,this._outputColorSpace=Tn,this.toneMapping=ir,this.toneMappingExposure=1;let M=this,I=!1,B=0,N=0,A=null,H=-1,se=null,y=new At,S=new At,W=null,z=new Qe(0),$=0,ee=t.width,V=t.height,ie=1,j=null,pe=null,me=new At(0,0,ee,V),be=new At(0,0,ee,V),it=!1,ut=new aa,q=!1,te=!1,Ee=new Dt,ge=new Dt,He=new k,Pe=new At,Ye={background:null,fog:null,environment:null,overrideMaterial:null,isScene:!0},pt=!1;function Ze(){return A===null?ie:1}let D=i;function gn(x,P){return t.getContext(x,P)}try{let x={alpha:!0,depth:r,stencil:o,antialias:a,premultipliedAlpha:c,preserveDrawingBuffer:l,powerPreference:u,failIfMajorPerformanceCaveat:f};if("setAttribute"in t&&t.setAttribute("data-engine","three.js r169"),t.addEventListener("webglcontextlost",K,!1),t.addEventListener("webglcontextrestored",ue,!1),t.addEventListener("webglcontextcreationerror",he,!1),D===null){let P="webgl2";if(D=gn(P,x),D===null)throw gn(P)?new Error("Error creating WebGL context with your selected attributes."):new Error("Error creating WebGL context.")}}catch(x){throw console.error("THREE.WebGLRenderer: "+x.message),x}let qe,et,Oe,xt,Ue,T,_,O,Y,J,X,Me,le,ve,tt,ne,ye,ke,Fe,_e,Xe,Ve,_t,R;function fe(){qe=new ZA(D),qe.init(),Ve=new I1(D,qe),et=new jA(D,qe,e,Ve),Oe=new w1(D),et.reverseDepthBuffer&&Oe.buffers.depth.setReversed(!0),xt=new QA(D),Ue=new f1,T=new C1(D,qe,Oe,Ue,et,Ve,xt),_=new $A(M),O=new YA(M),Y=new sC(D),_t=new zA(D,Y),J=new KA(D,Y,xt,_t),X=new tD(D,J,Y,xt),Fe=new eD(D,et,T),ne=new WA(Ue),Me=new d1(M,_,O,qe,et,_t,ne),le=new P1(M,Ue),ve=new p1,tt=new x1(qe),ke=new VA(M,_,O,Oe,X,h,c),ye=new b1(M,X,et),R=new L1(D,xt,et,Oe),_e=new GA(D,qe,xt),Xe=new JA(D,qe,xt),xt.programs=Me.programs,M.capabilities=et,M.extensions=qe,M.properties=Ue,M.renderLists=ve,M.shadowMap=ye,M.state=Oe,M.info=xt}fe();let G=new Wp(M,D);this.xr=G,this.getContext=function(){return D},this.getContextAttributes=function(){return D.getContextAttributes()},this.forceContextLoss=function(){let x=qe.get("WEBGL_lose_context");x&&x.loseContext()},this.forceContextRestore=function(){let x=qe.get("WEBGL_lose_context");x&&x.restoreContext()},this.getPixelRatio=function(){return ie},this.setPixelRatio=function(x){x!==void 0&&(ie=x,this.setSize(ee,V,!1))},this.getSize=function(x){return x.set(ee,V)},this.setSize=function(x,P,F=!0){if(G.isPresenting){console.warn("THREE.WebGLRenderer: Can't change size while VR device is presenting.");return}ee=x,V=P,t.width=Math.floor(x*ie),t.height=Math.floor(P*ie),F===!0&&(t.style.width=x+"px",t.style.height=P+"px"),this.setViewport(0,0,x,P)},this.getDrawingBufferSize=function(x){return x.set(ee*ie,V*ie).floor()},this.setDrawingBufferSize=function(x,P,F){ee=x,V=P,ie=F,t.width=Math.floor(x*F),t.height=Math.floor(P*F),this.setViewport(0,0,x,P)},this.getCurrentViewport=function(x){return x.copy(y)},this.getViewport=function(x){return x.copy(me)},this.setViewport=function(x,P,F,U){x.isVector4?me.set(x.x,x.y,x.z,x.w):me.set(x,P,F,U),Oe.viewport(y.copy(me).multiplyScalar(ie).round())},this.getScissor=function(x){return x.copy(be)},this.setScissor=function(x,P,F,U){x.isVector4?be.set(x.x,x.y,x.z,x.w):be.set(x,P,F,U),Oe.scissor(S.copy(be).multiplyScalar(ie).round())},this.getScissorTest=function(){return it},this.setScissorTest=function(x){Oe.setScissorTest(it=x)},this.setOpaqueSort=function(x){j=x},this.setTransparentSort=function(x){pe=x},this.getClearColor=function(x){return x.copy(ke.getClearColor())},this.setClearColor=function(){ke.setClearColor.apply(ke,arguments)},this.getClearAlpha=function(){return ke.getClearAlpha()},this.setClearAlpha=function(){ke.setClearAlpha.apply(ke,arguments)},this.clear=function(x=!0,P=!0,F=!0){let U=0;if(x){let L=!1;if(A!==null){let re=A.texture.format;L=re===dm||re===um||re===lm}if(L){let re=A.texture.type,de=re===Fi||re===Wr||re===ia||re===ns||re===am||re===cm,xe=ke.getClearColor(),Se=ke.getClearAlpha(),Re=xe.r,Le=xe.g,we=xe.b;de?(p[0]=Re,p[1]=Le,p[2]=we,p[3]=Se,D.clearBufferuiv(D.COLOR,0,p)):(v[0]=Re,v[1]=Le,v[2]=we,v[3]=Se,D.clearBufferiv(D.COLOR,0,v))}else U|=D.COLOR_BUFFER_BIT}P&&(U|=D.DEPTH_BUFFER_BIT,D.clearDepth(this.capabilities.reverseDepthBuffer?0:1)),F&&(U|=D.STENCIL_BUFFER_BIT,this.state.buffers.stencil.setMask(4294967295)),D.clear(U)},this.clearColor=function(){this.clear(!0,!1,!1)},this.clearDepth=function(){this.clear(!1,!0,!1)},this.clearStencil=function(){this.clear(!1,!1,!0)},this.dispose=function(){t.removeEventListener("webglcontextlost",K,!1),t.removeEventListener("webglcontextrestored",ue,!1),t.removeEventListener("webglcontextcreationerror",he,!1),ve.dispose(),tt.dispose(),Ue.dispose(),_.dispose(),O.dispose(),X.dispose(),_t.dispose(),R.dispose(),Me.dispose(),G.dispose(),G.removeEventListener("sessionstart",vm),G.removeEventListener("sessionend",ym),cr.stop()};function K(x){x.preventDefault(),console.log("THREE.WebGLRenderer: Context Lost."),I=!0}function ue(){console.log("THREE.WebGLRenderer: Context Restored."),I=!1;let x=xt.autoReset,P=ye.enabled,F=ye.autoUpdate,U=ye.needsUpdate,L=ye.type;fe(),xt.autoReset=x,ye.enabled=P,ye.autoUpdate=F,ye.needsUpdate=U,ye.type=L}function he(x){console.error("THREE.WebGLRenderer: A WebGL context could not be created. Reason: ",x.statusMessage)}function Ke(x){let P=x.target;P.removeEventListener("dispose",Ke),Lt(P)}function Lt(x){rn(x),Ue.remove(x)}function rn(x){let P=Ue.get(x).programs;P!==void 0&&(P.forEach(function(F){Me.releaseProgram(F)}),x.isShaderMaterial&&Me.releaseShaderCache(x))}this.renderBufferDirect=function(x,P,F,U,L,re){P===null&&(P=Ye);let de=L.isMesh&&L.matrixWorld.determinant()<0,xe=ux(x,P,F,U,L);Oe.setMaterial(U,de);let Se=F.index,Re=1;if(U.wireframe===!0){if(Se=J.getWireframeAttribute(F),Se===void 0)return;Re=2}let Le=F.drawRange,we=F.attributes.position,dt=Le.start*Re,Et=(Le.start+Le.count)*Re;re!==null&&(dt=Math.max(dt,re.start*Re),Et=Math.min(Et,(re.start+re.count)*Re)),Se!==null?(dt=Math.max(dt,0),Et=Math.min(Et,Se.count)):we!=null&&(dt=Math.max(dt,0),Et=Math.min(Et,we.count));let wt=Et-dt;if(wt<0||wt===1/0)return;_t.setup(L,U,xe,F,Se);let vn,at=_e;if(Se!==null&&(vn=Y.get(Se),at=Xe,at.setIndex(vn)),L.isMesh)U.wireframe===!0?(Oe.setLineWidth(U.wireframeLinewidth*Ze()),at.setMode(D.LINES)):at.setMode(D.TRIANGLES);else if(L.isLine){let Te=U.linewidth;Te===void 0&&(Te=1),Oe.setLineWidth(Te*Ze()),L.isLineSegments?at.setMode(D.LINES):L.isLineLoop?at.setMode(D.LINE_LOOP):at.setMode(D.LINE_STRIP)}else L.isPoints?at.setMode(D.POINTS):L.isSprite&&at.setMode(D.TRIANGLES);if(L.isBatchedMesh)if(L._multiDrawInstances!==null)at.renderMultiDrawInstances(L._multiDrawStarts,L._multiDrawCounts,L._multiDrawCount,L._multiDrawInstances);else if(qe.get("WEBGL_multi_draw"))at.renderMultiDraw(L._multiDrawStarts,L._multiDrawCounts,L._multiDrawCount);else{let Te=L._multiDrawStarts,Gt=L._multiDrawCounts,ct=L._multiDrawCount,kn=Se?Y.get(Se).bytesPerElement:1,Jr=Ue.get(U).currentProgram.getUniforms();for(let yn=0;yn<ct;yn++)Jr.setValue(D,"_gl_DrawID",yn),at.render(Te[yn]/kn,Gt[yn])}else if(L.isInstancedMesh)at.renderInstances(dt,wt,L.count);else if(F.isInstancedBufferGeometry){let Te=F._maxInstanceCount!==void 0?F._maxInstanceCount:1/0,Gt=Math.min(F.instanceCount,Te);at.renderInstances(dt,wt,Gt)}else at.render(dt,wt)};function rt(x,P,F){x.transparent===!0&&x.side===Yn&&x.forceSinglePass===!1?(x.side=fn,x.needsUpdate=!0,fa(x,P,F),x.side=rr,x.needsUpdate=!0,fa(x,P,F),x.side=Yn):fa(x,P,F)}this.compile=function(x,P,F=null){F===null&&(F=x),m=tt.get(F),m.init(P),C.push(m),F.traverseVisible(function(L){L.isLight&&L.layers.test(P.layers)&&(m.pushLight(L),L.castShadow&&m.pushShadow(L))}),x!==F&&x.traverseVisible(function(L){L.isLight&&L.layers.test(P.layers)&&(m.pushLight(L),L.castShadow&&m.pushShadow(L))}),m.setupLights();let U=new Set;return x.traverse(function(L){if(!(L.isMesh||L.isPoints||L.isLine||L.isSprite))return;let re=L.material;if(re)if(Array.isArray(re))for(let de=0;de<re.length;de++){let xe=re[de];rt(xe,F,L),U.add(xe)}else rt(re,F,L),U.add(re)}),C.pop(),m=null,U},this.compileAsync=function(x,P,F=null){let U=this.compile(x,P,F);return new Promise(L=>{function re(){if(U.forEach(function(de){Ue.get(de).currentProgram.isReady()&&U.delete(de)}),U.size===0){L(x);return}setTimeout(re,10)}qe.get("KHR_parallel_shader_compile")!==null?re():setTimeout(re,10)})};let on=null;function di(x){on&&on(x)}function vm(){cr.stop()}function ym(){cr.start()}let cr=new ix;cr.setAnimationLoop(di),typeof self<"u"&&cr.setContext(self),this.setAnimationLoop=function(x){on=x,G.setAnimationLoop(x),x===null?cr.stop():cr.start()},G.addEventListener("sessionstart",vm),G.addEventListener("sessionend",ym),this.render=function(x,P){if(P!==void 0&&P.isCamera!==!0){console.error("THREE.WebGLRenderer.render: camera is not an instance of THREE.Camera.");return}if(I===!0)return;if(x.matrixWorldAutoUpdate===!0&&x.updateMatrixWorld(),P.parent===null&&P.matrixWorldAutoUpdate===!0&&P.updateMatrixWorld(),G.enabled===!0&&G.isPresenting===!0&&(G.cameraAutoUpdate===!0&&G.updateCamera(P),P=G.getCamera()),x.isScene===!0&&x.onBeforeRender(M,x,P,A),m=tt.get(x,C.length),m.init(P),C.push(m),ge.multiplyMatrices(P.projectionMatrix,P.matrixWorldInverse),ut.setFromProjectionMatrix(ge),te=this.localClippingEnabled,q=ne.init(this.clippingPlanes,te),E=ve.get(x,g.length),E.init(),g.push(E),G.enabled===!0&&G.isPresenting===!0){let re=M.xr.getDepthSensingMesh();re!==null&&mu(re,P,-1/0,M.sortObjects)}mu(x,P,0,M.sortObjects),E.finish(),M.sortObjects===!0&&E.sort(j,pe),pt=G.enabled===!1||G.isPresenting===!1||G.hasDepthSensing()===!1,pt&&ke.addToRenderList(E,x),this.info.render.frame++,q===!0&&ne.beginShadows();let F=m.state.shadowsArray;ye.render(F,x,P),q===!0&&ne.endShadows(),this.info.autoReset===!0&&this.info.reset();let U=E.opaque,L=E.transmissive;if(m.setupLights(),P.isArrayCamera){let re=P.cameras;if(L.length>0)for(let de=0,xe=re.length;de<xe;de++){let Se=re[de];xm(U,L,x,Se)}pt&&ke.render(x);for(let de=0,xe=re.length;de<xe;de++){let Se=re[de];_m(E,x,Se,Se.viewport)}}else L.length>0&&xm(U,L,x,P),pt&&ke.render(x),_m(E,x,P);A!==null&&(T.updateMultisampleRenderTarget(A),T.updateRenderTargetMipmap(A)),x.isScene===!0&&x.onAfterRender(M,x,P),_t.resetDefaultState(),H=-1,se=null,C.pop(),C.length>0?(m=C[C.length-1],q===!0&&ne.setGlobalState(M.clippingPlanes,m.state.camera)):m=null,g.pop(),g.length>0?E=g[g.length-1]:E=null};function mu(x,P,F,U){if(x.visible===!1)return;if(x.layers.test(P.layers)){if(x.isGroup)F=x.renderOrder;else if(x.isLOD)x.autoUpdate===!0&&x.update(P);else if(x.isLight)m.pushLight(x),x.castShadow&&m.pushShadow(x);else if(x.isSprite){if(!x.frustumCulled||ut.intersectsSprite(x)){U&&Pe.setFromMatrixPosition(x.matrixWorld).applyMatrix4(ge);let de=X.update(x),xe=x.material;xe.visible&&E.push(x,de,xe,F,Pe.z,null)}}else if((x.isMesh||x.isLine||x.isPoints)&&(!x.frustumCulled||ut.intersectsObject(x))){let de=X.update(x),xe=x.material;if(U&&(x.boundingSphere!==void 0?(x.boundingSphere===null&&x.computeBoundingSphere(),Pe.copy(x.boundingSphere.center)):(de.boundingSphere===null&&de.computeBoundingSphere(),Pe.copy(de.boundingSphere.center)),Pe.applyMatrix4(x.matrixWorld).applyMatrix4(ge)),Array.isArray(xe)){let Se=de.groups;for(let Re=0,Le=Se.length;Re<Le;Re++){let we=Se[Re],dt=xe[we.materialIndex];dt&&dt.visible&&E.push(x,de,dt,F,Pe.z,we)}}else xe.visible&&E.push(x,de,xe,F,Pe.z,null)}}let re=x.children;for(let de=0,xe=re.length;de<xe;de++)mu(re[de],P,F,U)}function _m(x,P,F,U){let L=x.opaque,re=x.transmissive,de=x.transparent;m.setupLightsView(F),q===!0&&ne.setGlobalState(M.clippingPlanes,F),U&&Oe.viewport(y.copy(U)),L.length>0&&da(L,P,F),re.length>0&&da(re,P,F),de.length>0&&da(de,P,F),Oe.buffers.depth.setTest(!0),Oe.buffers.depth.setMask(!0),Oe.buffers.color.setMask(!0),Oe.setPolygonOffset(!1)}function xm(x,P,F,U){if((F.isScene===!0?F.overrideMaterial:null)!==null)return;m.state.transmissionRenderTarget[U.id]===void 0&&(m.state.transmissionRenderTarget[U.id]=new Ui(1,1,{generateMipmaps:!0,type:qe.has("EXT_color_buffer_half_float")||qe.has("EXT_color_buffer_float")?la:Fi,minFilter:jr,samples:4,stencilBuffer:o,resolveDepthBuffer:!1,resolveStencilBuffer:!1,colorSpace:lt.workingColorSpace}));let re=m.state.transmissionRenderTarget[U.id],de=U.viewport||y;re.setSize(de.z,de.w);let xe=M.getRenderTarget();M.setRenderTarget(re),M.getClearColor(z),$=M.getClearAlpha(),$<1&&M.setClearColor(16777215,.5),M.clear(),pt&&ke.render(F);let Se=M.toneMapping;M.toneMapping=ir;let Re=U.viewport;if(U.viewport!==void 0&&(U.viewport=void 0),m.setupLightsView(U),q===!0&&ne.setGlobalState(M.clippingPlanes,U),da(x,F,U),T.updateMultisampleRenderTarget(re),T.updateRenderTargetMipmap(re),qe.has("WEBGL_multisampled_render_to_texture")===!1){let Le=!1;for(let we=0,dt=P.length;we<dt;we++){let Et=P[we],wt=Et.object,vn=Et.geometry,at=Et.material,Te=Et.group;if(at.side===Yn&&wt.layers.test(U.layers)){let Gt=at.side;at.side=fn,at.needsUpdate=!0,Em(wt,F,U,vn,at,Te),at.side=Gt,at.needsUpdate=!0,Le=!0}}Le===!0&&(T.updateMultisampleRenderTarget(re),T.updateRenderTargetMipmap(re))}M.setRenderTarget(xe),M.setClearColor(z,$),Re!==void 0&&(U.viewport=Re),M.toneMapping=Se}function da(x,P,F){let U=P.isScene===!0?P.overrideMaterial:null;for(let L=0,re=x.length;L<re;L++){let de=x[L],xe=de.object,Se=de.geometry,Re=U===null?de.material:U,Le=de.group;xe.layers.test(F.layers)&&Em(xe,P,F,Se,Re,Le)}}function Em(x,P,F,U,L,re){x.onBeforeRender(M,P,F,U,L,re),x.modelViewMatrix.multiplyMatrices(F.matrixWorldInverse,x.matrixWorld),x.normalMatrix.getNormalMatrix(x.modelViewMatrix),L.onBeforeRender(M,P,F,U,x,re),L.transparent===!0&&L.side===Yn&&L.forceSinglePass===!1?(L.side=fn,L.needsUpdate=!0,M.renderBufferDirect(F,P,U,L,x,re),L.side=rr,L.needsUpdate=!0,M.renderBufferDirect(F,P,U,L,x,re),L.side=Yn):M.renderBufferDirect(F,P,U,L,x,re),x.onAfterRender(M,P,F,U,L,re)}function fa(x,P,F){P.isScene!==!0&&(P=Ye);let U=Ue.get(x),L=m.state.lights,re=m.state.shadowsArray,de=L.state.version,xe=Me.getParameters(x,L.state,re,P,F),Se=Me.getProgramCacheKey(xe),Re=U.programs;U.environment=x.isMeshStandardMaterial?P.environment:null,U.fog=P.fog,U.envMap=(x.isMeshStandardMaterial?O:_).get(x.envMap||U.environment),U.envMapRotation=U.environment!==null&&x.envMap===null?P.environmentRotation:x.envMapRotation,Re===void 0&&(x.addEventListener("dispose",Ke),Re=new Map,U.programs=Re);let Le=Re.get(Se);if(Le!==void 0){if(U.currentProgram===Le&&U.lightsStateVersion===de)return bm(x,xe),Le}else xe.uniforms=Me.getUniforms(x),x.onBeforeCompile(xe,M),Le=Me.acquireProgram(xe,Se),Re.set(Se,Le),U.uniforms=xe.uniforms;let we=U.uniforms;return(!x.isShaderMaterial&&!x.isRawShaderMaterial||x.clipping===!0)&&(we.clippingPlanes=ne.uniform),bm(x,xe),U.needsLights=fx(x),U.lightsStateVersion=de,U.needsLights&&(we.ambientLightColor.value=L.state.ambient,we.lightProbe.value=L.state.probe,we.directionalLights.value=L.state.directional,we.directionalLightShadows.value=L.state.directionalShadow,we.spotLights.value=L.state.spot,we.spotLightShadows.value=L.state.spotShadow,we.rectAreaLights.value=L.state.rectArea,we.ltc_1.value=L.state.rectAreaLTC1,we.ltc_2.value=L.state.rectAreaLTC2,we.pointLights.value=L.state.point,we.pointLightShadows.value=L.state.pointShadow,we.hemisphereLights.value=L.state.hemi,we.directionalShadowMap.value=L.state.directionalShadowMap,we.directionalShadowMatrix.value=L.state.directionalShadowMatrix,we.spotShadowMap.value=L.state.spotShadowMap,we.spotLightMatrix.value=L.state.spotLightMatrix,we.spotLightMap.value=L.state.spotLightMap,we.pointShadowMap.value=L.state.pointShadowMap,we.pointShadowMatrix.value=L.state.pointShadowMatrix),U.currentProgram=Le,U.uniformsList=null,Le}function Sm(x){if(x.uniformsList===null){let P=x.currentProgram.getUniforms();x.uniformsList=Jo.seqWithValue(P.seq,x.uniforms)}return x.uniformsList}function bm(x,P){let F=Ue.get(x);F.outputColorSpace=P.outputColorSpace,F.batching=P.batching,F.batchingColor=P.batchingColor,F.instancing=P.instancing,F.instancingColor=P.instancingColor,F.instancingMorph=P.instancingMorph,F.skinning=P.skinning,F.morphTargets=P.morphTargets,F.morphNormals=P.morphNormals,F.morphColors=P.morphColors,F.morphTargetsCount=P.morphTargetsCount,F.numClippingPlanes=P.numClippingPlanes,F.numIntersection=P.numClipIntersection,F.vertexAlphas=P.vertexAlphas,F.vertexTangents=P.vertexTangents,F.toneMapping=P.toneMapping}function ux(x,P,F,U,L){P.isScene!==!0&&(P=Ye),T.resetTextureUnits();let re=P.fog,de=U.isMeshStandardMaterial?P.environment:null,xe=A===null?M.outputColorSpace:A.isXRRenderTarget===!0?A.texture.colorSpace:ar,Se=(U.isMeshStandardMaterial?O:_).get(U.envMap||de),Re=U.vertexColors===!0&&!!F.attributes.color&&F.attributes.color.itemSize===4,Le=!!F.attributes.tangent&&(!!U.normalMap||U.anisotropy>0),we=!!F.morphAttributes.position,dt=!!F.morphAttributes.normal,Et=!!F.morphAttributes.color,wt=ir;U.toneMapped&&(A===null||A.isXRRenderTarget===!0)&&(wt=M.toneMapping);let vn=F.morphAttributes.position||F.morphAttributes.normal||F.morphAttributes.color,at=vn!==void 0?vn.length:0,Te=Ue.get(U),Gt=m.state.lights;if(q===!0&&(te===!0||x!==se)){let In=x===se&&U.id===H;ne.setState(U,x,In)}let ct=!1;U.version===Te.__version?(Te.needsLights&&Te.lightsStateVersion!==Gt.state.version||Te.outputColorSpace!==xe||L.isBatchedMesh&&Te.batching===!1||!L.isBatchedMesh&&Te.batching===!0||L.isBatchedMesh&&Te.batchingColor===!0&&L.colorTexture===null||L.isBatchedMesh&&Te.batchingColor===!1&&L.colorTexture!==null||L.isInstancedMesh&&Te.instancing===!1||!L.isInstancedMesh&&Te.instancing===!0||L.isSkinnedMesh&&Te.skinning===!1||!L.isSkinnedMesh&&Te.skinning===!0||L.isInstancedMesh&&Te.instancingColor===!0&&L.instanceColor===null||L.isInstancedMesh&&Te.instancingColor===!1&&L.instanceColor!==null||L.isInstancedMesh&&Te.instancingMorph===!0&&L.morphTexture===null||L.isInstancedMesh&&Te.instancingMorph===!1&&L.morphTexture!==null||Te.envMap!==Se||U.fog===!0&&Te.fog!==re||Te.numClippingPlanes!==void 0&&(Te.numClippingPlanes!==ne.numPlanes||Te.numIntersection!==ne.numIntersection)||Te.vertexAlphas!==Re||Te.vertexTangents!==Le||Te.morphTargets!==we||Te.morphNormals!==dt||Te.morphColors!==Et||Te.toneMapping!==wt||Te.morphTargetsCount!==at)&&(ct=!0):(ct=!0,Te.__version=U.version);let kn=Te.currentProgram;ct===!0&&(kn=fa(U,P,L));let Jr=!1,yn=!1,gu=!1,Rt=kn.getUniforms(),Hi=Te.uniforms;if(Oe.useProgram(kn.program)&&(Jr=!0,yn=!0,gu=!0),U.id!==H&&(H=U.id,yn=!0),Jr||se!==x){et.reverseDepthBuffer?(Ee.copy(x.projectionMatrix),BT(Ee),HT(Ee),Rt.setValue(D,"projectionMatrix",Ee)):Rt.setValue(D,"projectionMatrix",x.projectionMatrix),Rt.setValue(D,"viewMatrix",x.matrixWorldInverse);let In=Rt.map.cameraPosition;In!==void 0&&In.setValue(D,He.setFromMatrixPosition(x.matrixWorld)),et.logarithmicDepthBuffer&&Rt.setValue(D,"logDepthBufFC",2/(Math.log(x.far+1)/Math.LN2)),(U.isMeshPhongMaterial||U.isMeshToonMaterial||U.isMeshLambertMaterial||U.isMeshBasicMaterial||U.isMeshStandardMaterial||U.isShaderMaterial)&&Rt.setValue(D,"isOrthographic",x.isOrthographicCamera===!0),se!==x&&(se=x,yn=!0,gu=!0)}if(L.isSkinnedMesh){Rt.setOptional(D,L,"bindMatrix"),Rt.setOptional(D,L,"bindMatrixInverse");let In=L.skeleton;In&&(In.boneTexture===null&&In.computeBoneTexture(),Rt.setValue(D,"boneTexture",In.boneTexture,T))}L.isBatchedMesh&&(Rt.setOptional(D,L,"batchingTexture"),Rt.setValue(D,"batchingTexture",L._matricesTexture,T),Rt.setOptional(D,L,"batchingIdTexture"),Rt.setValue(D,"batchingIdTexture",L._indirectTexture,T),Rt.setOptional(D,L,"batchingColorTexture"),L._colorsTexture!==null&&Rt.setValue(D,"batchingColorTexture",L._colorsTexture,T));let vu=F.morphAttributes;if((vu.position!==void 0||vu.normal!==void 0||vu.color!==void 0)&&Fe.update(L,F,kn),(yn||Te.receiveShadow!==L.receiveShadow)&&(Te.receiveShadow=L.receiveShadow,Rt.setValue(D,"receiveShadow",L.receiveShadow)),U.isMeshGouraudMaterial&&U.envMap!==null&&(Hi.envMap.value=Se,Hi.flipEnvMap.value=Se.isCubeTexture&&Se.isRenderTargetTexture===!1?-1:1),U.isMeshStandardMaterial&&U.envMap===null&&P.environment!==null&&(Hi.envMapIntensity.value=P.environmentIntensity),yn&&(Rt.setValue(D,"toneMappingExposure",M.toneMappingExposure),Te.needsLights&&dx(Hi,gu),re&&U.fog===!0&&le.refreshFogUniforms(Hi,re),le.refreshMaterialUniforms(Hi,U,ie,V,m.state.transmissionRenderTarget[x.id]),Jo.upload(D,Sm(Te),Hi,T)),U.isShaderMaterial&&U.uniformsNeedUpdate===!0&&(Jo.upload(D,Sm(Te),Hi,T),U.uniformsNeedUpdate=!1),U.isSpriteMaterial&&Rt.setValue(D,"center",L.center),Rt.setValue(D,"modelViewMatrix",L.modelViewMatrix),Rt.setValue(D,"normalMatrix",L.normalMatrix),Rt.setValue(D,"modelMatrix",L.matrixWorld),U.isShaderMaterial||U.isRawShaderMaterial){let In=U.uniformsGroups;for(let yu=0,hx=In.length;yu<hx;yu++){let Mm=In[yu];R.update(Mm,kn),R.bind(Mm,kn)}}return kn}function dx(x,P){x.ambientLightColor.needsUpdate=P,x.lightProbe.needsUpdate=P,x.directionalLights.needsUpdate=P,x.directionalLightShadows.needsUpdate=P,x.pointLights.needsUpdate=P,x.pointLightShadows.needsUpdate=P,x.spotLights.needsUpdate=P,x.spotLightShadows.needsUpdate=P,x.rectAreaLights.needsUpdate=P,x.hemisphereLights.needsUpdate=P}function fx(x){return x.isMeshLambertMaterial||x.isMeshToonMaterial||x.isMeshPhongMaterial||x.isMeshStandardMaterial||x.isShadowMaterial||x.isShaderMaterial&&x.lights===!0}this.getActiveCubeFace=function(){return B},this.getActiveMipmapLevel=function(){return N},this.getRenderTarget=function(){return A},this.setRenderTargetTextures=function(x,P,F){Ue.get(x.texture).__webglTexture=P,Ue.get(x.depthTexture).__webglTexture=F;let U=Ue.get(x);U.__hasExternalTextures=!0,U.__autoAllocateDepthBuffer=F===void 0,U.__autoAllocateDepthBuffer||qe.has("WEBGL_multisampled_render_to_texture")===!0&&(console.warn("THREE.WebGLRenderer: Render-to-texture extension was disabled because an external texture was provided"),U.__useRenderToTexture=!1)},this.setRenderTargetFramebuffer=function(x,P){let F=Ue.get(x);F.__webglFramebuffer=P,F.__useDefaultFramebuffer=P===void 0},this.setRenderTarget=function(x,P=0,F=0){A=x,B=P,N=F;let U=!0,L=null,re=!1,de=!1;if(x){let Se=Ue.get(x);if(Se.__useDefaultFramebuffer!==void 0)Oe.bindFramebuffer(D.FRAMEBUFFER,null),U=!1;else if(Se.__webglFramebuffer===void 0)T.setupRenderTarget(x);else if(Se.__hasExternalTextures)T.rebindTextures(x,Ue.get(x.texture).__webglTexture,Ue.get(x.depthTexture).__webglTexture);else if(x.depthBuffer){let we=x.depthTexture;if(Se.__boundDepthTexture!==we){if(we!==null&&Ue.has(we)&&(x.width!==we.image.width||x.height!==we.image.height))throw new Error("WebGLRenderTarget: Attached DepthTexture is initialized to the incorrect size.");T.setupDepthRenderbuffer(x)}}let Re=x.texture;(Re.isData3DTexture||Re.isDataArrayTexture||Re.isCompressedArrayTexture)&&(de=!0);let Le=Ue.get(x).__webglFramebuffer;x.isWebGLCubeRenderTarget?(Array.isArray(Le[P])?L=Le[P][F]:L=Le[P],re=!0):x.samples>0&&T.useMultisampledRTT(x)===!1?L=Ue.get(x).__webglMultisampledFramebuffer:Array.isArray(Le)?L=Le[F]:L=Le,y.copy(x.viewport),S.copy(x.scissor),W=x.scissorTest}else y.copy(me).multiplyScalar(ie).floor(),S.copy(be).multiplyScalar(ie).floor(),W=it;if(Oe.bindFramebuffer(D.FRAMEBUFFER,L)&&U&&Oe.drawBuffers(x,L),Oe.viewport(y),Oe.scissor(S),Oe.setScissorTest(W),re){let Se=Ue.get(x.texture);D.framebufferTexture2D(D.FRAMEBUFFER,D.COLOR_ATTACHMENT0,D.TEXTURE_CUBE_MAP_POSITIVE_X+P,Se.__webglTexture,F)}else if(de){let Se=Ue.get(x.texture),Re=P||0;D.framebufferTextureLayer(D.FRAMEBUFFER,D.COLOR_ATTACHMENT0,Se.__webglTexture,F||0,Re)}H=-1},this.readRenderTargetPixels=function(x,P,F,U,L,re,de){if(!(x&&x.isWebGLRenderTarget)){console.error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");return}let xe=Ue.get(x).__webglFramebuffer;if(x.isWebGLCubeRenderTarget&&de!==void 0&&(xe=xe[de]),xe){Oe.bindFramebuffer(D.FRAMEBUFFER,xe);try{let Se=x.texture,Re=Se.format,Le=Se.type;if(!et.textureFormatReadable(Re)){console.error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not in RGBA or implementation defined format.");return}if(!et.textureTypeReadable(Le)){console.error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not in UnsignedByteType or implementation defined type.");return}P>=0&&P<=x.width-U&&F>=0&&F<=x.height-L&&D.readPixels(P,F,U,L,Ve.convert(Re),Ve.convert(Le),re)}finally{let Se=A!==null?Ue.get(A).__webglFramebuffer:null;Oe.bindFramebuffer(D.FRAMEBUFFER,Se)}}},this.readRenderTargetPixelsAsync=async function(x,P,F,U,L,re,de){if(!(x&&x.isWebGLRenderTarget))throw new Error("THREE.WebGLRenderer.readRenderTargetPixels: renderTarget is not THREE.WebGLRenderTarget.");let xe=Ue.get(x).__webglFramebuffer;if(x.isWebGLCubeRenderTarget&&de!==void 0&&(xe=xe[de]),xe){let Se=x.texture,Re=Se.format,Le=Se.type;if(!et.textureFormatReadable(Re))throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in RGBA or implementation defined format.");if(!et.textureTypeReadable(Le))throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: renderTarget is not in UnsignedByteType or implementation defined type.");if(P>=0&&P<=x.width-U&&F>=0&&F<=x.height-L){Oe.bindFramebuffer(D.FRAMEBUFFER,xe);let we=D.createBuffer();D.bindBuffer(D.PIXEL_PACK_BUFFER,we),D.bufferData(D.PIXEL_PACK_BUFFER,re.byteLength,D.STREAM_READ),D.readPixels(P,F,U,L,Ve.convert(Re),Ve.convert(Le),0);let dt=A!==null?Ue.get(A).__webglFramebuffer:null;Oe.bindFramebuffer(D.FRAMEBUFFER,dt);let Et=D.fenceSync(D.SYNC_GPU_COMMANDS_COMPLETE,0);return D.flush(),await UT(D,Et,4),D.bindBuffer(D.PIXEL_PACK_BUFFER,we),D.getBufferSubData(D.PIXEL_PACK_BUFFER,0,re),D.deleteBuffer(we),D.deleteSync(Et),re}else throw new Error("THREE.WebGLRenderer.readRenderTargetPixelsAsync: requested read bounds are out of range.")}},this.copyFramebufferToTexture=function(x,P=null,F=0){x.isTexture!==!0&&(Tl("WebGLRenderer: copyFramebufferToTexture function signature has changed."),P=arguments[0]||null,x=arguments[1]);let U=Math.pow(2,-F),L=Math.floor(x.image.width*U),re=Math.floor(x.image.height*U),de=P!==null?P.x:0,xe=P!==null?P.y:0;T.setTexture2D(x,0),D.copyTexSubImage2D(D.TEXTURE_2D,F,0,0,de,xe,L,re),Oe.unbindTexture()},this.copyTextureToTexture=function(x,P,F=null,U=null,L=0){x.isTexture!==!0&&(Tl("WebGLRenderer: copyTextureToTexture function signature has changed."),U=arguments[0]||null,x=arguments[1],P=arguments[2],L=arguments[3]||0,F=null);let re,de,xe,Se,Re,Le;F!==null?(re=F.max.x-F.min.x,de=F.max.y-F.min.y,xe=F.min.x,Se=F.min.y):(re=x.image.width,de=x.image.height,xe=0,Se=0),U!==null?(Re=U.x,Le=U.y):(Re=0,Le=0);let we=Ve.convert(P.format),dt=Ve.convert(P.type);T.setTexture2D(P,0),D.pixelStorei(D.UNPACK_FLIP_Y_WEBGL,P.flipY),D.pixelStorei(D.UNPACK_PREMULTIPLY_ALPHA_WEBGL,P.premultiplyAlpha),D.pixelStorei(D.UNPACK_ALIGNMENT,P.unpackAlignment);let Et=D.getParameter(D.UNPACK_ROW_LENGTH),wt=D.getParameter(D.UNPACK_IMAGE_HEIGHT),vn=D.getParameter(D.UNPACK_SKIP_PIXELS),at=D.getParameter(D.UNPACK_SKIP_ROWS),Te=D.getParameter(D.UNPACK_SKIP_IMAGES),Gt=x.isCompressedTexture?x.mipmaps[L]:x.image;D.pixelStorei(D.UNPACK_ROW_LENGTH,Gt.width),D.pixelStorei(D.UNPACK_IMAGE_HEIGHT,Gt.height),D.pixelStorei(D.UNPACK_SKIP_PIXELS,xe),D.pixelStorei(D.UNPACK_SKIP_ROWS,Se),x.isDataTexture?D.texSubImage2D(D.TEXTURE_2D,L,Re,Le,re,de,we,dt,Gt.data):x.isCompressedTexture?D.compressedTexSubImage2D(D.TEXTURE_2D,L,Re,Le,Gt.width,Gt.height,we,Gt.data):D.texSubImage2D(D.TEXTURE_2D,L,Re,Le,re,de,we,dt,Gt),D.pixelStorei(D.UNPACK_ROW_LENGTH,Et),D.pixelStorei(D.UNPACK_IMAGE_HEIGHT,wt),D.pixelStorei(D.UNPACK_SKIP_PIXELS,vn),D.pixelStorei(D.UNPACK_SKIP_ROWS,at),D.pixelStorei(D.UNPACK_SKIP_IMAGES,Te),L===0&&P.generateMipmaps&&D.generateMipmap(D.TEXTURE_2D),Oe.unbindTexture()},this.copyTextureToTexture3D=function(x,P,F=null,U=null,L=0){x.isTexture!==!0&&(Tl("WebGLRenderer: copyTextureToTexture3D function signature has changed."),F=arguments[0]||null,U=arguments[1]||null,x=arguments[2],P=arguments[3],L=arguments[4]||0);let re,de,xe,Se,Re,Le,we,dt,Et,wt=x.isCompressedTexture?x.mipmaps[L]:x.image;F!==null?(re=F.max.x-F.min.x,de=F.max.y-F.min.y,xe=F.max.z-F.min.z,Se=F.min.x,Re=F.min.y,Le=F.min.z):(re=wt.width,de=wt.height,xe=wt.depth,Se=0,Re=0,Le=0),U!==null?(we=U.x,dt=U.y,Et=U.z):(we=0,dt=0,Et=0);let vn=Ve.convert(P.format),at=Ve.convert(P.type),Te;if(P.isData3DTexture)T.setTexture3D(P,0),Te=D.TEXTURE_3D;else if(P.isDataArrayTexture||P.isCompressedArrayTexture)T.setTexture2DArray(P,0),Te=D.TEXTURE_2D_ARRAY;else{console.warn("THREE.WebGLRenderer.copyTextureToTexture3D: only supports THREE.DataTexture3D and THREE.DataTexture2DArray.");return}D.pixelStorei(D.UNPACK_FLIP_Y_WEBGL,P.flipY),D.pixelStorei(D.UNPACK_PREMULTIPLY_ALPHA_WEBGL,P.premultiplyAlpha),D.pixelStorei(D.UNPACK_ALIGNMENT,P.unpackAlignment);let Gt=D.getParameter(D.UNPACK_ROW_LENGTH),ct=D.getParameter(D.UNPACK_IMAGE_HEIGHT),kn=D.getParameter(D.UNPACK_SKIP_PIXELS),Jr=D.getParameter(D.UNPACK_SKIP_ROWS),yn=D.getParameter(D.UNPACK_SKIP_IMAGES);D.pixelStorei(D.UNPACK_ROW_LENGTH,wt.width),D.pixelStorei(D.UNPACK_IMAGE_HEIGHT,wt.height),D.pixelStorei(D.UNPACK_SKIP_PIXELS,Se),D.pixelStorei(D.UNPACK_SKIP_ROWS,Re),D.pixelStorei(D.UNPACK_SKIP_IMAGES,Le),x.isDataTexture||x.isData3DTexture?D.texSubImage3D(Te,L,we,dt,Et,re,de,xe,vn,at,wt.data):P.isCompressedArrayTexture?D.compressedTexSubImage3D(Te,L,we,dt,Et,re,de,xe,vn,wt.data):D.texSubImage3D(Te,L,we,dt,Et,re,de,xe,vn,at,wt),D.pixelStorei(D.UNPACK_ROW_LENGTH,Gt),D.pixelStorei(D.UNPACK_IMAGE_HEIGHT,ct),D.pixelStorei(D.UNPACK_SKIP_PIXELS,kn),D.pixelStorei(D.UNPACK_SKIP_ROWS,Jr),D.pixelStorei(D.UNPACK_SKIP_IMAGES,yn),L===0&&P.generateMipmaps&&D.generateMipmap(Te),Oe.unbindTexture()},this.initRenderTarget=function(x){Ue.get(x).__webglFramebuffer===void 0&&T.setupRenderTarget(x)},this.initTexture=function(x){x.isCubeTexture?T.setTextureCube(x,0):x.isData3DTexture?T.setTexture3D(x,0):x.isDataArrayTexture||x.isCompressedArrayTexture?T.setTexture2DArray(x,0):T.setTexture2D(x,0),Oe.unbindTexture()},this.resetState=function(){B=0,N=0,A=null,Oe.reset(),_t.reset()},typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}get coordinateSystem(){return Oi}get outputColorSpace(){return this._outputColorSpace}set outputColorSpace(e){this._outputColorSpace=e;let t=this.getContext();t.drawingBufferColorSpace=e===fm?"display-p3":"srgb",t.unpackColorSpace=lt.workingColorSpace===Ql?"display-p3":"srgb"}};var Wl=class extends pn{constructor(){super(),this.isScene=!0,this.type="Scene",this.background=null,this.environment=null,this.fog=null,this.backgroundBlurriness=0,this.backgroundIntensity=1,this.backgroundRotation=new li,this.environmentIntensity=1,this.environmentRotation=new li,this.overrideMaterial=null,typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("observe",{detail:this}))}copy(e,t){return super.copy(e,t),e.background!==null&&(this.background=e.background.clone()),e.environment!==null&&(this.environment=e.environment.clone()),e.fog!==null&&(this.fog=e.fog.clone()),this.backgroundBlurriness=e.backgroundBlurriness,this.backgroundIntensity=e.backgroundIntensity,this.backgroundRotation.copy(e.backgroundRotation),this.environmentIntensity=e.environmentIntensity,this.environmentRotation.copy(e.environmentRotation),e.overrideMaterial!==null&&(this.overrideMaterial=e.overrideMaterial.clone()),this.matrixAutoUpdate=e.matrixAutoUpdate,this}toJSON(e){let t=super.toJSON(e);return this.fog!==null&&(t.object.fog=this.fog.toJSON()),this.backgroundBlurriness>0&&(t.object.backgroundBlurriness=this.backgroundBlurriness),this.backgroundIntensity!==1&&(t.object.backgroundIntensity=this.backgroundIntensity),t.object.backgroundRotation=this.backgroundRotation.toArray(),this.environmentIntensity!==1&&(t.object.environmentIntensity=this.environmentIntensity),t.object.environmentRotation=this.environmentRotation.toArray(),t}};var Yr=class extends qr{constructor(e){super(),this.isMeshStandardMaterial=!0,this.defines={STANDARD:""},this.type="MeshStandardMaterial",this.color=new Qe(16777215),this.roughness=1,this.metalness=0,this.map=null,this.lightMap=null,this.lightMapIntensity=1,this.aoMap=null,this.aoMapIntensity=1,this.emissive=new Qe(0),this.emissiveIntensity=1,this.emissiveMap=null,this.bumpMap=null,this.bumpScale=1,this.normalMap=null,this.normalMapType=J0,this.normalScale=new nt(1,1),this.displacementMap=null,this.displacementScale=1,this.displacementBias=0,this.roughnessMap=null,this.metalnessMap=null,this.alphaMap=null,this.envMap=null,this.envMapRotation=new li,this.envMapIntensity=1,this.wireframe=!1,this.wireframeLinewidth=1,this.wireframeLinecap="round",this.wireframeLinejoin="round",this.flatShading=!1,this.fog=!0,this.setValues(e)}copy(e){return super.copy(e),this.defines={STANDARD:""},this.color.copy(e.color),this.roughness=e.roughness,this.metalness=e.metalness,this.map=e.map,this.lightMap=e.lightMap,this.lightMapIntensity=e.lightMapIntensity,this.aoMap=e.aoMap,this.aoMapIntensity=e.aoMapIntensity,this.emissive.copy(e.emissive),this.emissiveMap=e.emissiveMap,this.emissiveIntensity=e.emissiveIntensity,this.bumpMap=e.bumpMap,this.bumpScale=e.bumpScale,this.normalMap=e.normalMap,this.normalMapType=e.normalMapType,this.normalScale.copy(e.normalScale),this.displacementMap=e.displacementMap,this.displacementScale=e.displacementScale,this.displacementBias=e.displacementBias,this.roughnessMap=e.roughnessMap,this.metalnessMap=e.metalnessMap,this.alphaMap=e.alphaMap,this.envMap=e.envMap,this.envMapRotation.copy(e.envMapRotation),this.envMapIntensity=e.envMapIntensity,this.wireframe=e.wireframe,this.wireframeLinewidth=e.wireframeLinewidth,this.wireframeLinecap=e.wireframeLinecap,this.wireframeLinejoin=e.wireframeLinejoin,this.flatShading=e.flatShading,this.fog=e.fog,this}};function xl(n,e,t){return!n||!t&&n.constructor===e?n:typeof e.BYTES_PER_ELEMENT=="number"?new e(n):Array.prototype.slice.call(n)}function O1(n){return ArrayBuffer.isView(n)&&!(n instanceof DataView)}var os=class{constructor(e,t,i,r){this.parameterPositions=e,this._cachedIndex=0,this.resultBuffer=r!==void 0?r:new t.constructor(i),this.sampleValues=t,this.valueSize=i,this.settings=null,this.DefaultSettings_={}}evaluate(e){let t=this.parameterPositions,i=this._cachedIndex,r=t[i],o=t[i-1];n:{e:{let s;t:{i:if(!(e<r)){for(let a=i+2;;){if(r===void 0){if(e<o)break i;return i=t.length,this._cachedIndex=i,this.copySampleValue_(i-1)}if(i===a)break;if(o=r,r=t[++i],e<r)break e}s=t.length;break t}if(!(e>=o)){let a=t[1];e<a&&(i=2,o=a);for(let c=i-2;;){if(o===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(i===c)break;if(r=o,o=t[--i-1],e>=o)break e}s=i,i=0;break t}break n}for(;i<s;){let a=i+s>>>1;e<t[a]?s=a:i=a+1}if(r=t[i],o=t[i-1],o===void 0)return this._cachedIndex=0,this.copySampleValue_(0);if(r===void 0)return i=t.length,this._cachedIndex=i,this.copySampleValue_(i-1)}this._cachedIndex=i,this.intervalChanged_(i,o,r)}return this.interpolate_(i,o,e,r)}getSettings_(){return this.settings||this.DefaultSettings_}copySampleValue_(e){let t=this.resultBuffer,i=this.sampleValues,r=this.valueSize,o=e*r;for(let s=0;s!==r;++s)t[s]=i[o+s];return t}interpolate_(){throw new Error("call to abstract method")}intervalChanged_(){}},$p=class extends os{constructor(e,t,i,r){super(e,t,i,r),this._weightPrev=-0,this._offsetPrev=-0,this._weightNext=-0,this._offsetNext=-0,this.DefaultSettings_={endingStart:V_,endingEnd:V_}}intervalChanged_(e,t,i){let r=this.parameterPositions,o=e-2,s=e+1,a=r[o],c=r[s];if(a===void 0)switch(this.getSettings_().endingStart){case z_:o=e,a=2*t-i;break;case G_:o=r.length-2,a=t+r[o]-r[o+1];break;default:o=e,a=i}if(c===void 0)switch(this.getSettings_().endingEnd){case z_:s=e,c=2*i-t;break;case G_:s=1,c=i+r[1]-r[0];break;default:s=e-1,c=t}let l=(i-t)*.5,u=this.valueSize;this._weightPrev=l/(t-a),this._weightNext=l/(c-i),this._offsetPrev=o*u,this._offsetNext=s*u}interpolate_(e,t,i,r){let o=this.resultBuffer,s=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=this._offsetPrev,f=this._offsetNext,h=this._weightPrev,p=this._weightNext,v=(i-t)/(r-t),E=v*v,m=E*v,g=-h*m+2*h*E-h*v,C=(1+h)*m+(-1.5-2*h)*E+(-.5+h)*v+1,M=(-1-p)*m+(1.5+p)*E+.5*v,I=p*m-p*E;for(let B=0;B!==a;++B)o[B]=g*s[u+B]+C*s[l+B]+M*s[c+B]+I*s[f+B];return o}},qp=class extends os{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e,t,i,r){let o=this.resultBuffer,s=this.sampleValues,a=this.valueSize,c=e*a,l=c-a,u=(i-t)/(r-t),f=1-u;for(let h=0;h!==a;++h)o[h]=s[l+h]*f+s[c+h]*u;return o}},Xp=class extends os{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e){return this.copySampleValue_(e-1)}},Jn=class{constructor(e,t,i,r){if(e===void 0)throw new Error("THREE.KeyframeTrack: track name is undefined");if(t===void 0||t.length===0)throw new Error("THREE.KeyframeTrack: no keyframes in track named "+e);this.name=e,this.times=xl(t,this.TimeBufferType),this.values=xl(i,this.ValueBufferType),this.setInterpolation(r||this.DefaultInterpolation)}static toJSON(e){let t=e.constructor,i;if(t.toJSON!==this.toJSON)i=t.toJSON(e);else{i={name:e.name,times:xl(e.times,Array),values:xl(e.values,Array)};let r=e.getInterpolation();r!==e.DefaultInterpolation&&(i.interpolation=r)}return i.type=e.ValueTypeName,i}InterpolantFactoryMethodDiscrete(e){return new Xp(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodLinear(e){return new qp(this.times,this.values,this.getValueSize(),e)}InterpolantFactoryMethodSmooth(e){return new $p(this.times,this.values,this.getValueSize(),e)}setInterpolation(e){let t;switch(e){case Cl:t=this.InterpolantFactoryMethodDiscrete;break;case Ip:t=this.InterpolantFactoryMethodLinear;break;case fh:t=this.InterpolantFactoryMethodSmooth;break}if(t===void 0){let i="unsupported interpolation for "+this.ValueTypeName+" keyframe track named "+this.name;if(this.createInterpolant===void 0)if(e!==this.DefaultInterpolation)this.setInterpolation(this.DefaultInterpolation);else throw new Error(i);return console.warn("THREE.KeyframeTrack:",i),this}return this.createInterpolant=t,this}getInterpolation(){switch(this.createInterpolant){case this.InterpolantFactoryMethodDiscrete:return Cl;case this.InterpolantFactoryMethodLinear:return Ip;case this.InterpolantFactoryMethodSmooth:return fh}}getValueSize(){return this.values.length/this.times.length}shift(e){if(e!==0){let t=this.times;for(let i=0,r=t.length;i!==r;++i)t[i]+=e}return this}scale(e){if(e!==1){let t=this.times;for(let i=0,r=t.length;i!==r;++i)t[i]*=e}return this}trim(e,t){let i=this.times,r=i.length,o=0,s=r-1;for(;o!==r&&i[o]<e;)++o;for(;s!==-1&&i[s]>t;)--s;if(++s,o!==0||s!==r){o>=s&&(s=Math.max(s,1),o=s-1);let a=this.getValueSize();this.times=i.slice(o,s),this.values=this.values.slice(o*a,s*a)}return this}validate(){let e=!0,t=this.getValueSize();t-Math.floor(t)!==0&&(console.error("THREE.KeyframeTrack: Invalid value size in track.",this),e=!1);let i=this.times,r=this.values,o=i.length;o===0&&(console.error("THREE.KeyframeTrack: Track is empty.",this),e=!1);let s=null;for(let a=0;a!==o;a++){let c=i[a];if(typeof c=="number"&&isNaN(c)){console.error("THREE.KeyframeTrack: Time is not a valid number.",this,a,c),e=!1;break}if(s!==null&&s>c){console.error("THREE.KeyframeTrack: Out of order keys.",this,a,c,s),e=!1;break}s=c}if(r!==void 0&&O1(r))for(let a=0,c=r.length;a!==c;++a){let l=r[a];if(isNaN(l)){console.error("THREE.KeyframeTrack: Value is not a valid number.",this,a,l),e=!1;break}}return e}optimize(){let e=this.times.slice(),t=this.values.slice(),i=this.getValueSize(),r=this.getInterpolation()===fh,o=e.length-1,s=1;for(let a=1;a<o;++a){let c=!1,l=e[a],u=e[a+1];if(l!==u&&(a!==1||l!==e[0]))if(r)c=!0;else{let f=a*i,h=f-i,p=f+i;for(let v=0;v!==i;++v){let E=t[f+v];if(E!==t[h+v]||E!==t[p+v]){c=!0;break}}}if(c){if(a!==s){e[s]=e[a];let f=a*i,h=s*i;for(let p=0;p!==i;++p)t[h+p]=t[f+p]}++s}}if(o>0){e[s]=e[o];for(let a=o*i,c=s*i,l=0;l!==i;++l)t[c+l]=t[a+l];++s}return s!==e.length?(this.times=e.slice(0,s),this.values=t.slice(0,s*i)):(this.times=e,this.values=t),this}clone(){let e=this.times.slice(),t=this.values.slice(),i=this.constructor,r=new i(this.name,e,t);return r.createInterpolant=this.createInterpolant,r}};Jn.prototype.TimeBufferType=Float32Array;Jn.prototype.ValueBufferType=Float32Array;Jn.prototype.DefaultInterpolation=Ip;var Zr=class extends Jn{constructor(e,t,i){super(e,t,i)}};Zr.prototype.ValueTypeName="bool";Zr.prototype.ValueBufferType=Array;Zr.prototype.DefaultInterpolation=Cl;Zr.prototype.InterpolantFactoryMethodLinear=void 0;Zr.prototype.InterpolantFactoryMethodSmooth=void 0;var Yp=class extends Jn{};Yp.prototype.ValueTypeName="color";var Zp=class extends Jn{};Zp.prototype.ValueTypeName="number";var Kp=class extends os{constructor(e,t,i,r){super(e,t,i,r)}interpolate_(e,t,i,r){let o=this.resultBuffer,s=this.sampleValues,a=this.valueSize,c=(i-t)/(r-t),l=e*a;for(let u=l+a;l!==u;l+=4)sr.slerpFlat(o,0,s,l-a,s,l,c);return o}},$l=class extends Jn{InterpolantFactoryMethodLinear(e){return new Kp(this.times,this.values,this.getValueSize(),e)}};$l.prototype.ValueTypeName="quaternion";$l.prototype.InterpolantFactoryMethodSmooth=void 0;var Kr=class extends Jn{constructor(e,t,i){super(e,t,i)}};Kr.prototype.ValueTypeName="string";Kr.prototype.ValueBufferType=Array;Kr.prototype.DefaultInterpolation=Cl;Kr.prototype.InterpolantFactoryMethodLinear=void 0;Kr.prototype.InterpolantFactoryMethodSmooth=void 0;var Jp=class extends Jn{};Jp.prototype.ValueTypeName="vector";var P0={enabled:!1,files:{},add:function(n,e){this.enabled!==!1&&(this.files[n]=e)},get:function(n){if(this.enabled!==!1)return this.files[n]},remove:function(n){delete this.files[n]},clear:function(){this.files={}}},Qp=class{constructor(e,t,i){let r=this,o=!1,s=0,a=0,c,l=[];this.onStart=void 0,this.onLoad=e,this.onProgress=t,this.onError=i,this.itemStart=function(u){a++,o===!1&&r.onStart!==void 0&&r.onStart(u,s,a),o=!0},this.itemEnd=function(u){s++,r.onProgress!==void 0&&r.onProgress(u,s,a),s===a&&(o=!1,r.onLoad!==void 0&&r.onLoad())},this.itemError=function(u){r.onError!==void 0&&r.onError(u)},this.resolveURL=function(u){return c?c(u):u},this.setURLModifier=function(u){return c=u,this},this.addHandler=function(u,f){return l.push(u,f),this},this.removeHandler=function(u){let f=l.indexOf(u);return f!==-1&&l.splice(f,2),this},this.getHandler=function(u){for(let f=0,h=l.length;f<h;f+=2){let p=l[f],v=l[f+1];if(p.global&&(p.lastIndex=0),p.test(u))return v}return null}}},k1=new Qp,ca=class{constructor(e){this.manager=e!==void 0?e:k1,this.crossOrigin="anonymous",this.withCredentials=!1,this.path="",this.resourcePath="",this.requestHeader={}}load(){}loadAsync(e,t){let i=this;return new Promise(function(r,o){i.load(e,r,t,o)})}parse(){}setCrossOrigin(e){return this.crossOrigin=e,this}setWithCredentials(e){return this.withCredentials=e,this}setPath(e){return this.path=e,this}setResourcePath(e){return this.resourcePath=e,this}setRequestHeader(e){return this.requestHeader=e,this}};ca.DEFAULT_MATERIAL_NAME="__DEFAULT";var em=class extends ca{constructor(e){super(e)}load(e,t,i,r){this.path!==void 0&&(e=this.path+e),e=this.manager.resolveURL(e);let o=this,s=P0.get(e);if(s!==void 0)return o.manager.itemStart(e),setTimeout(function(){t&&t(s),o.manager.itemEnd(e)},0),s;let a=ra("img");function c(){u(),P0.add(e,this),t&&t(this),o.manager.itemEnd(e)}function l(f){u(),r&&r(f),o.manager.itemError(e),o.manager.itemEnd(e)}function u(){a.removeEventListener("load",c,!1),a.removeEventListener("error",l,!1)}return a.addEventListener("load",c,!1),a.addEventListener("error",l,!1),e.slice(0,5)!=="data:"&&this.crossOrigin!==void 0&&(a.crossOrigin=this.crossOrigin),o.manager.itemStart(e),a.src=e,a}};var ql=class extends ca{constructor(e){super(e)}load(e,t,i,r){let o=new Cn,s=new em(this.manager);return s.setCrossOrigin(this.crossOrigin),s.setPath(this.path),s.load(e,function(a){o.image=a,o.needsUpdate=!0,t!==void 0&&t(o)},i,r),o}},Xl=class extends pn{constructor(e,t=1){super(),this.isLight=!0,this.type="Light",this.color=new Qe(e),this.intensity=t}dispose(){}copy(e,t){return super.copy(e,t),this.color.copy(e.color),this.intensity=e.intensity,this}toJSON(e){let t=super.toJSON(e);return t.object.color=this.color.getHex(),t.object.intensity=this.intensity,this.groundColor!==void 0&&(t.object.groundColor=this.groundColor.getHex()),this.distance!==void 0&&(t.object.distance=this.distance),this.angle!==void 0&&(t.object.angle=this.angle),this.decay!==void 0&&(t.object.decay=this.decay),this.penumbra!==void 0&&(t.object.penumbra=this.penumbra),this.shadow!==void 0&&(t.object.shadow=this.shadow.toJSON()),this.target!==void 0&&(t.object.target=this.target.uuid),t}};var zh=new Dt,L0=new k,O0=new k,tm=class{constructor(e){this.camera=e,this.intensity=1,this.bias=0,this.normalBias=0,this.radius=1,this.blurSamples=8,this.mapSize=new nt(512,512),this.map=null,this.mapPass=null,this.matrix=new Dt,this.autoUpdate=!0,this.needsUpdate=!1,this._frustum=new aa,this._frameExtents=new nt(1,1),this._viewportCount=1,this._viewports=[new At(0,0,1,1)]}getViewportCount(){return this._viewportCount}getFrustum(){return this._frustum}updateMatrices(e){let t=this.camera,i=this.matrix;L0.setFromMatrixPosition(e.matrixWorld),t.position.copy(L0),O0.setFromMatrixPosition(e.target.matrixWorld),t.lookAt(O0),t.updateMatrixWorld(),zh.multiplyMatrices(t.projectionMatrix,t.matrixWorldInverse),this._frustum.setFromProjectionMatrix(zh),i.set(.5,0,0,.5,0,.5,0,.5,0,0,.5,.5,0,0,0,1),i.multiply(zh)}getViewport(e){return this._viewports[e]}getFrameExtents(){return this._frameExtents}dispose(){this.map&&this.map.dispose(),this.mapPass&&this.mapPass.dispose()}copy(e){return this.camera=e.camera.clone(),this.intensity=e.intensity,this.bias=e.bias,this.radius=e.radius,this.mapSize.copy(e.mapSize),this}clone(){return new this.constructor().copy(this)}toJSON(){let e={};return this.intensity!==1&&(e.intensity=this.intensity),this.bias!==0&&(e.bias=this.bias),this.normalBias!==0&&(e.normalBias=this.normalBias),this.radius!==1&&(e.radius=this.radius),(this.mapSize.x!==512||this.mapSize.y!==512)&&(e.mapSize=this.mapSize.toArray()),e.camera=this.camera.toJSON(!1).object,delete e.camera.matrix,e}};var nm=class extends tm{constructor(){super(new Vl(-5,5,5,-5,.5,500)),this.isDirectionalLightShadow=!0}},ss=class extends Xl{constructor(e,t){super(e,t),this.isDirectionalLight=!0,this.type="DirectionalLight",this.position.copy(pn.DEFAULT_UP),this.updateMatrix(),this.target=new pn,this.shadow=new nm}dispose(){this.shadow.dispose()}copy(e){return super.copy(e),this.target=e.target.clone(),this.shadow=e.shadow.clone(),this}},Yl=class extends Xl{constructor(e,t){super(e,t),this.isAmbientLight=!0,this.type="AmbientLight"}};var Zl=class{constructor(e=!0){this.autoStart=e,this.startTime=0,this.oldTime=0,this.elapsedTime=0,this.running=!1}start(){this.startTime=k0(),this.oldTime=this.startTime,this.elapsedTime=0,this.running=!0}stop(){this.getElapsedTime(),this.running=!1,this.autoStart=!1}getElapsedTime(){return this.getDelta(),this.elapsedTime}getDelta(){let e=0;if(this.autoStart&&!this.running)return this.start(),0;if(this.running){let t=k0();e=(t-this.oldTime)/1e3,this.oldTime=t,this.elapsedTime+=e}return e}};function k0(){return performance.now()}var pm="\\[\\]\\.:\\/",F1=new RegExp("["+pm+"]","g"),mm="[^"+pm+"]",U1="[^"+pm.replace("\\.","")+"]",B1=/((?:WC+[\/:])*)/.source.replace("WC",mm),H1=/(WCOD+)?/.source.replace("WCOD",U1),V1=/(?:\.(WC+)(?:\[(.+)\])?)?/.source.replace("WC",mm),z1=/\.(WC+)(?:\[(.+)\])?/.source.replace("WC",mm),G1=new RegExp("^"+B1+H1+V1+z1+"$"),j1=["material","materials","bones","map"],im=class{constructor(e,t,i){let r=i||bt.parseTrackName(t);this._targetGroup=e,this._bindings=e.subscribe_(t,r)}getValue(e,t){this.bind();let i=this._targetGroup.nCachedObjects_,r=this._bindings[i];r!==void 0&&r.getValue(e,t)}setValue(e,t){let i=this._bindings;for(let r=this._targetGroup.nCachedObjects_,o=i.length;r!==o;++r)i[r].setValue(e,t)}bind(){let e=this._bindings;for(let t=this._targetGroup.nCachedObjects_,i=e.length;t!==i;++t)e[t].bind()}unbind(){let e=this._bindings;for(let t=this._targetGroup.nCachedObjects_,i=e.length;t!==i;++t)e[t].unbind()}},bt=class n{constructor(e,t,i){this.path=t,this.parsedPath=i||n.parseTrackName(t),this.node=n.findNode(e,this.parsedPath.nodeName),this.rootNode=e,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}static create(e,t,i){return e&&e.isAnimationObjectGroup?new n.Composite(e,t,i):new n(e,t,i)}static sanitizeNodeName(e){return e.replace(/\s/g,"_").replace(F1,"")}static parseTrackName(e){let t=G1.exec(e);if(t===null)throw new Error("PropertyBinding: Cannot parse trackName: "+e);let i={nodeName:t[2],objectName:t[3],objectIndex:t[4],propertyName:t[5],propertyIndex:t[6]},r=i.nodeName&&i.nodeName.lastIndexOf(".");if(r!==void 0&&r!==-1){let o=i.nodeName.substring(r+1);j1.indexOf(o)!==-1&&(i.nodeName=i.nodeName.substring(0,r),i.objectName=o)}if(i.propertyName===null||i.propertyName.length===0)throw new Error("PropertyBinding: can not parse propertyName from trackName: "+e);return i}static findNode(e,t){if(t===void 0||t===""||t==="."||t===-1||t===e.name||t===e.uuid)return e;if(e.skeleton){let i=e.skeleton.getBoneByName(t);if(i!==void 0)return i}if(e.children){let i=function(o){for(let s=0;s<o.length;s++){let a=o[s];if(a.name===t||a.uuid===t)return a;let c=i(a.children);if(c)return c}return null},r=i(e.children);if(r)return r}return null}_getValue_unavailable(){}_setValue_unavailable(){}_getValue_direct(e,t){e[t]=this.targetObject[this.propertyName]}_getValue_array(e,t){let i=this.resolvedProperty;for(let r=0,o=i.length;r!==o;++r)e[t++]=i[r]}_getValue_arrayElement(e,t){e[t]=this.resolvedProperty[this.propertyIndex]}_getValue_toArray(e,t){this.resolvedProperty.toArray(e,t)}_setValue_direct(e,t){this.targetObject[this.propertyName]=e[t]}_setValue_direct_setNeedsUpdate(e,t){this.targetObject[this.propertyName]=e[t],this.targetObject.needsUpdate=!0}_setValue_direct_setMatrixWorldNeedsUpdate(e,t){this.targetObject[this.propertyName]=e[t],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_array(e,t){let i=this.resolvedProperty;for(let r=0,o=i.length;r!==o;++r)i[r]=e[t++]}_setValue_array_setNeedsUpdate(e,t){let i=this.resolvedProperty;for(let r=0,o=i.length;r!==o;++r)i[r]=e[t++];this.targetObject.needsUpdate=!0}_setValue_array_setMatrixWorldNeedsUpdate(e,t){let i=this.resolvedProperty;for(let r=0,o=i.length;r!==o;++r)i[r]=e[t++];this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_arrayElement(e,t){this.resolvedProperty[this.propertyIndex]=e[t]}_setValue_arrayElement_setNeedsUpdate(e,t){this.resolvedProperty[this.propertyIndex]=e[t],this.targetObject.needsUpdate=!0}_setValue_arrayElement_setMatrixWorldNeedsUpdate(e,t){this.resolvedProperty[this.propertyIndex]=e[t],this.targetObject.matrixWorldNeedsUpdate=!0}_setValue_fromArray(e,t){this.resolvedProperty.fromArray(e,t)}_setValue_fromArray_setNeedsUpdate(e,t){this.resolvedProperty.fromArray(e,t),this.targetObject.needsUpdate=!0}_setValue_fromArray_setMatrixWorldNeedsUpdate(e,t){this.resolvedProperty.fromArray(e,t),this.targetObject.matrixWorldNeedsUpdate=!0}_getValue_unbound(e,t){this.bind(),this.getValue(e,t)}_setValue_unbound(e,t){this.bind(),this.setValue(e,t)}bind(){let e=this.node,t=this.parsedPath,i=t.objectName,r=t.propertyName,o=t.propertyIndex;if(e||(e=n.findNode(this.rootNode,t.nodeName),this.node=e),this.getValue=this._getValue_unavailable,this.setValue=this._setValue_unavailable,!e){console.warn("THREE.PropertyBinding: No target node found for track: "+this.path+".");return}if(i){let l=t.objectIndex;switch(i){case"materials":if(!e.material){console.error("THREE.PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!e.material.materials){console.error("THREE.PropertyBinding: Can not bind to material.materials as node.material does not have a materials array.",this);return}e=e.material.materials;break;case"bones":if(!e.skeleton){console.error("THREE.PropertyBinding: Can not bind to bones as node does not have a skeleton.",this);return}e=e.skeleton.bones;for(let u=0;u<e.length;u++)if(e[u].name===l){l=u;break}break;case"map":if("map"in e){e=e.map;break}if(!e.material){console.error("THREE.PropertyBinding: Can not bind to material as node does not have a material.",this);return}if(!e.material.map){console.error("THREE.PropertyBinding: Can not bind to material.map as node.material does not have a map.",this);return}e=e.material.map;break;default:if(e[i]===void 0){console.error("THREE.PropertyBinding: Can not bind to objectName of node undefined.",this);return}e=e[i]}if(l!==void 0){if(e[l]===void 0){console.error("THREE.PropertyBinding: Trying to bind to objectIndex of objectName, but is undefined.",this,e);return}e=e[l]}}let s=e[r];if(s===void 0){let l=t.nodeName;console.error("THREE.PropertyBinding: Trying to update property for track: "+l+"."+r+" but it wasn't found.",e);return}let a=this.Versioning.None;this.targetObject=e,e.needsUpdate!==void 0?a=this.Versioning.NeedsUpdate:e.matrixWorldNeedsUpdate!==void 0&&(a=this.Versioning.MatrixWorldNeedsUpdate);let c=this.BindingType.Direct;if(o!==void 0){if(r==="morphTargetInfluences"){if(!e.geometry){console.error("THREE.PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.",this);return}if(!e.geometry.morphAttributes){console.error("THREE.PropertyBinding: Can not bind to morphTargetInfluences because node does not have a geometry.morphAttributes.",this);return}e.morphTargetDictionary[o]!==void 0&&(o=e.morphTargetDictionary[o])}c=this.BindingType.ArrayElement,this.resolvedProperty=s,this.propertyIndex=o}else s.fromArray!==void 0&&s.toArray!==void 0?(c=this.BindingType.HasFromToArray,this.resolvedProperty=s):Array.isArray(s)?(c=this.BindingType.EntireArray,this.resolvedProperty=s):this.propertyName=r;this.getValue=this.GetterByBindingType[c],this.setValue=this.SetterByBindingTypeAndVersioning[c][a]}unbind(){this.node=null,this.getValue=this._getValue_unbound,this.setValue=this._setValue_unbound}};bt.Composite=im;bt.prototype.BindingType={Direct:0,EntireArray:1,ArrayElement:2,HasFromToArray:3};bt.prototype.Versioning={None:0,NeedsUpdate:1,MatrixWorldNeedsUpdate:2};bt.prototype.GetterByBindingType=[bt.prototype._getValue_direct,bt.prototype._getValue_array,bt.prototype._getValue_arrayElement,bt.prototype._getValue_toArray];bt.prototype.SetterByBindingTypeAndVersioning=[[bt.prototype._setValue_direct,bt.prototype._setValue_direct_setNeedsUpdate,bt.prototype._setValue_direct_setMatrixWorldNeedsUpdate],[bt.prototype._setValue_array,bt.prototype._setValue_array_setNeedsUpdate,bt.prototype._setValue_array_setMatrixWorldNeedsUpdate],[bt.prototype._setValue_arrayElement,bt.prototype._setValue_arrayElement_setNeedsUpdate,bt.prototype._setValue_arrayElement_setMatrixWorldNeedsUpdate],[bt.prototype._setValue_fromArray,bt.prototype._setValue_fromArray_setNeedsUpdate,bt.prototype._setValue_fromArray_setMatrixWorldNeedsUpdate]];var _V=new Float32Array(1);var F0=new Dt,Kl=class{constructor(e,t,i=0,r=1/0){this.ray=new Ll(e,t),this.near=i,this.far=r,this.camera=null,this.layers=new sa,this.params={Mesh:{},Line:{threshold:1},LOD:{},Points:{threshold:1},Sprite:{}}}set(e,t){this.ray.set(e,t)}setFromCamera(e,t){t.isPerspectiveCamera?(this.ray.origin.setFromMatrixPosition(t.matrixWorld),this.ray.direction.set(e.x,e.y,.5).unproject(t).sub(this.ray.origin).normalize(),this.camera=t):t.isOrthographicCamera?(this.ray.origin.set(e.x,e.y,(t.near+t.far)/(t.near-t.far)).unproject(t),this.ray.direction.set(0,0,-1).transformDirection(t.matrixWorld),this.camera=t):console.error("THREE.Raycaster: Unsupported camera type: "+t.type)}setFromXRController(e){return F0.identity().extractRotation(e.matrixWorld),this.ray.origin.setFromMatrixPosition(e.matrixWorld),this.ray.direction.set(0,0,-1).applyMatrix4(F0),this}intersectObject(e,t=!0,i=[]){return rm(e,this,i,t),i.sort(U0),i}intersectObjects(e,t=!0,i=[]){for(let r=0,o=e.length;r<o;r++)rm(e[r],this,i,t);return i.sort(U0),i}};function U0(n,e){return n.distance-e.distance}function rm(n,e,t,i){let r=!0;if(n.layers.test(e.layers)&&n.raycast(e,t)===!1&&(r=!1),r===!0&&i===!0){let o=n.children;for(let s=0,a=o.length;s<a;s++)rm(o[s],e,t,!0)}}typeof __THREE_DEVTOOLS__<"u"&&__THREE_DEVTOOLS__.dispatchEvent(new CustomEvent("register",{detail:{revision:"169"}}));typeof window<"u"&&(window.__THREE__?console.warn("WARNING: Multiple instances of Three.js being imported."):window.__THREE__="169");var $1=2.4,gm=3.5,q1=.06,mn=9,cx=1.5,X1=-9.6,Y1=.952,Z1=10,K1=620,J1=6,tu=class{renderer;scene=new Wl;camera;card=new tr;ropePoints=[];ropePrev=[];strap;strapGeometry;clock=new Zl;host;options;disposables=[];resizeObserver;pointer=null;frame=0;anchor=new k(0,2.35,0);flipFrom=0;flipTo=0;flipStartedAt=0;tmp=new k;tmp2=new k;raycaster=new Kl;constructor(e,t){this.host=e,this.options=t,this.renderer=new jl({antialias:!0,alpha:!0}),this.renderer.setPixelRatio(Math.min(window.devicePixelRatio||1,2)),this.renderer.outputColorSpace=Tn,this.renderer.toneMapping=om,this.renderer.toneMappingExposure=1.05;let i=this.renderer.domElement;i.style.display="block",i.style.width="100%",i.style.height="100%",i.style.touchAction="none",i.style.cursor="grab",e.appendChild(i),this.camera=new nn(34,1,.1,100),this.camera.position.set(0,0,11),this.camera.lookAt(0,-.2,0);let r=new Yl(16777215,.9),o=new ss(16777215,2.1);o.position.set(-3.2,4.5,6);let s=new ss(9426687,1.2);s.position.set(4.5,-1.5,-4);let a=new ss(16771535,.7);a.position.set(3.5,2.5,3.5),this.scene.add(r,o,s,a);let c=new ql,l=c.load(t.frontTexture),u=c.load(t.backTexture);for(let g of[l,u])g.colorSpace=Tn,g.anisotropy=this.renderer.capabilities.getMaxAnisotropy(),this.disposables.push(g);let f=new Yr({color:15328470,roughness:.72,metalness:.05}),h=new Yr({map:l,roughness:.42,metalness:.12}),p=new Yr({map:u,roughness:.46,metalness:.1});this.disposables.push(f,h,p);let v=new Xr($1,gm,q1);this.disposables.push(v);let E=new dn(v,[f,f,f,f,h,p]);this.card.add(E),this.scene.add(this.card);for(let g=0;g<=mn;g+=1){let C=g/mn,M=new k(this.anchor.x,this.anchor.y-C*cx,this.anchor.z);this.ropePoints.push(M),this.ropePrev.push(M.clone())}this.strapGeometry=new Bi,this.strapGeometry.setAttribute("position",new hn(new Float32Array((mn+1)*2*3),3));let m=new Yr({color:1778736,roughness:.85,metalness:.1,side:Yn});this.disposables.push(m),this.strap=new dn(this.strapGeometry,m),this.scene.add(this.strap),this.resizeObserver=new ResizeObserver(()=>this.resize()),this.resizeObserver.observe(e),this.resize(),i.addEventListener("pointerdown",this.onPointerDown),i.addEventListener("pointermove",this.onPointerMove),i.addEventListener("pointerup",this.onPointerUp),i.addEventListener("pointercancel",this.onPointerUp),this.loop()}getState(){return{x:this.card.position.x,y:this.card.position.y,tilt:this.card.rotation.z,flip:this.card.rotation.y}}dispose(){cancelAnimationFrame(this.frame),this.resizeObserver.disconnect();let e=this.renderer.domElement;e.removeEventListener("pointerdown",this.onPointerDown),e.removeEventListener("pointermove",this.onPointerMove),e.removeEventListener("pointerup",this.onPointerUp),e.removeEventListener("pointercancel",this.onPointerUp);for(let t of this.disposables)t.dispose();this.renderer.dispose(),e.remove()}resize(){let e=Math.max(1,this.host.clientWidth),t=Math.max(1,this.host.clientHeight);this.renderer.setSize(e,t,!1),this.camera.aspect=e/t,this.camera.updateProjectionMatrix()}onPointerDown=e=>{let t=this.pick(e);t&&(this.renderer.domElement.setPointerCapture(e.pointerId),this.renderer.domElement.style.cursor="grabbing",this.pointer={id:e.pointerId,startX:e.clientX,startY:e.clientY,dragging:!0,grabOffset:t.point.clone().sub(this.card.position)})};onPointerMove=e=>{let t=this.pointer;if(!t||t.id!==e.pointerId)return;let i=this.worldPointAtCardDepth(e.clientX,e.clientY),r=this.ropePoints[mn];this.ropePrev[mn].copy(r),r.copy(i).sub(t.grabOffset).add(this.tmp2.set(0,gm/2,0))};onPointerUp=e=>{let t=this.pointer;if(!t||t.id!==e.pointerId)return;let i=Math.hypot(e.clientX-t.startX,e.clientY-t.startY);this.pointer=null,this.renderer.domElement.style.cursor="grab",i<J1&&this.flip()};pick(e){let t=this.ndc(e.clientX,e.clientY);this.raycaster.setFromCamera(t,this.camera);let i=this.raycaster.intersectObject(this.card,!0);return i.length?i[0]:null}ndc(e,t){let i=this.renderer.domElement.getBoundingClientRect();return new nt((e-i.left)/i.width*2-1,-((t-i.top)/i.height)*2+1)}worldPointAtCardDepth(e,t){let i=new k(this.ndc(e,t).x,this.ndc(e,t).y,.5);i.unproject(this.camera);let r=i.sub(this.camera.position).normalize(),o=(this.card.position.z-this.camera.position.z)/r.z;return this.camera.position.clone().addScaledVector(r,o)}flip(){this.flipFrom=this.card.rotation.y,this.flipTo=this.card.rotation.y+Math.PI,this.flipStartedAt=performance.now(),this.options.onFlip?.()}step(e){let t=!!this.pointer?.dragging;for(let a=1;a<=mn;a+=1){let c=this.ropePoints[a],l=this.ropePrev[a];t&&a===mn||(this.tmp.copy(c).sub(l).multiplyScalar(Y1),l.copy(c),c.add(this.tmp),c.y+=X1*e*e)}let i=cx/mn;for(let a=0;a<Z1;a+=1){for(let c=1;c<=mn;c+=1){let l=this.ropePoints[c-1],u=this.ropePoints[c],f=this.tmp.copy(u).sub(l),h=f.length()||1e-6,p=(h-i)/h;c-1===0?u.addScaledVector(f,-p):(l.addScaledVector(f,p*.5),u.addScaledVector(f,-p*.5))}this.ropePoints[0].copy(this.anchor)}let r=this.ropePoints[mn],o=this.tmp.copy(r).sub(this.ropePoints[mn-1]).normalize();this.card.position.set(r.x,r.y-gm/2,r.z);let s=Math.atan2(o.x,-o.y);if(this.flipStartedAt){let a=Math.min(1,(performance.now()-this.flipStartedAt)/K1),c=1-Math.pow(1-a,3);this.card.rotation.y=this.flipFrom+(this.flipTo-this.flipFrom)*c,a>=1&&(this.flipStartedAt=0)}this.card.rotation.z+=(s-this.card.rotation.z)*.45,this.updateStrap()}updateStrap(){let e=this.strapGeometry.getAttribute("position"),t=.075,i=new k,r=new k;for(let s=0;s<=mn;s+=1){let a=this.ropePoints[s],c=this.ropePoints[Math.min(s+1,mn)],l=this.ropePoints[Math.max(s-1,0)];r.copy(c).sub(l).normalize(),i.set(-r.y,r.x,0).normalize().multiplyScalar(t),e.setXYZ(s*2,a.x+i.x,a.y+i.y,a.z),e.setXYZ(s*2+1,a.x-i.x,a.y-i.y,a.z)}e.needsUpdate=!0;let o=[];for(let s=0;s<mn;s+=1){let a=s*2;o.push(a,a+1,a+2,a+1,a+3,a+2)}this.strapGeometry.setIndex(o),this.strapGeometry.computeVertexNormals(),this.strapGeometry.computeBoundingSphere()}loop=()=>{this.frame=requestAnimationFrame(this.loop);let e=Math.min(this.clock.getDelta(),1/30);this.step(e/2),this.step(e/2),this.renderer.render(this.scene,this.camera)}};var Q1=["host"],nu=class n{host;sound=ce(Po);card;ngAfterViewInit(){this.card=new tu(this.host.nativeElement,{frontTexture:"./data/card-front.jpg",backTexture:"./data/card-back.png",onFlip:()=>this.sound.play()})}ngOnDestroy(){this.card?.dispose()}static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-card3d"]],viewQuery:function(t,i){if(t&1&&Oc(Q1,7),t&2){let r;Zf(r=Kf())&&(i.host=r.first)}},decls:2,vars:0,consts:[["host",""],[1,"card3d-host"]],template:function(t,i){t&1&&Be(0,"div",1,0)},styles:["[_nghost-%COMP%]{display:block;width:100%;height:100%}.card3d-host[_ngcontent-%COMP%]{width:100%;height:100%}"]})};var iu=class n{static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-about-section"]],decls:131,vars:11,consts:[["id","about",1,"section","about-section","reveal",2,"padding-top","80px","padding-bottom","20px"],[1,"about-grid"],[1,"about-left","reveal-left"],[2,"display","inline-flex","align-items","center","gap","8px","font-family","var(--mono)","font-size","10px","text-transform","uppercase","letter-spacing","0.16em","margin-bottom","24px","color","var(--fg-muted)"],[2,"width","8px","height","8px","border-radius","50%","background","#1cce79","box-shadow","0 0 10px #1cce79cc"],[3,"appTranslate"],[1,"about-title",2,"margin-bottom","8px"],[1,"about-title-stack"],[1,"about-hello",2,"display","inline-block",3,"appTranslate"],[1,"about-quote"],[1,"about-quote-mark"],[1,"about-body",2,"font-size","1.15rem","max-width","600px","margin-bottom","20px","margin-top","16px",3,"appTranslateHtml"],[1,"hero-actions",2,"margin-bottom","24px","justify-content","flex-start"],["href","#work",1,"btn","primary","magnetic"],[1,"fa-solid","fa-arrow-right","btn-arrow"],["href","#contact",1,"btn","ghost","magnetic"],[1,"fa-solid","fa-paper-plane"],[1,"hero-socials",2,"margin-top","0"],["href","https://github.com/nancyahmedzzz","target","_blank","title","GitHub",1,"hero-social"],[1,"fa-brands","fa-github"],["href","https://www.linkedin.com/in/nancy-ahmed-/","target","_blank","title","LinkedIn",1,"hero-social"],[1,"fa-brands","fa-linkedin-in"],["href","./data/CV.pdf","target","_blank","title","Resume",1,"hero-social"],[1,"fa-regular","fa-file-pdf"],[1,"about-stats",2,"margin-top","0","padding-top","24px","border-top","1px solid var(--line)"],[1,"about-stat",2,"border","none","padding","0"],[1,"about-stat-num"],[1,"about-stat-label",3,"appTranslate"],["id","aboutRight",1,"about-right",2,"position","relative","display","flex","justify-content","center","align-items","flex-start","height","100%","min-height","600px","overflow","visible"],[2,"position","absolute","top","40%","left","50%","transform","translate(-50%,-50%)","width","500px","height","500px","background","radial-gradient(circle, rgba(20,184,166,0.13) 0%, rgba(14,165,233,0.08) 45%, transparent 70%)","filter","blur(60px)","z-index","0","pointer-events","none","border-radius","50%"],[1,"card3d-slot",2,"position","absolute","top","-70px","left","50%","transform","translateX(-50%)","width","340px","height","620px","z-index","10"]],template:function(t,i){t&1&&(d(0,"    "),b(1,"section",0),d(2,`
      `),b(3,"div",1),d(4,`
        `),b(5,"div",2),d(6,`
          `),b(7,"div",3),d(8,`
            `),b(9,"div",4),d(10,`
            `),w(),d(11,`
            `),b(12,"span",5),d(13,"BASED IN EGYPT \u2022 OPEN FOR WORK"),w(),d(14,`
          `),w(),d(15,`
          `),b(16,"h2",6),d(17,`
            `),b(18,"span",7)(19,"span",5),d(20,"Hi, I'm"),w(),d(21," "),b(22,"span",8),d(23,`Nancy
                Ahmed`),w()(),d(24,`
          `),w(),d(25,`
          `),b(26,"div",9),d(27,`
            `),b(28,"div",10),d(29,'"'),w(),d(30,`
            `),b(31,"blockquote",5),d(32,`A passionate .NET Backend Developer from Egypt, specializing in building clean, scalable APIs
              and high-performance database solutions. I thrive on turning complex problems into elegant, maintainable
              code.`),w(),d(33,`
          `),w(),d(34,`
          `),b(35,"div",11),d(36,`
            I build clean, scalable `),b(37,"strong"),d(38,".NET"),w(),d(39," backend APIs with performance-focused "),b(40,"strong"),d(41,`SQL
              Server`),w(),d(42,", and modern tooling like "),b(43,"strong"),d(44,"Docker"),w(),d(45," and "),b(46,"strong"),d(47,"GitHub"),w(),d(48,`.
          `),w(),d(49,`
          `),b(50,"div",12),d(51,`
            `),b(52,"a",13),d(53,`
              `),b(54,"span",5),d(55,"Projects"),w(),d(56," "),Q(57,"i",14),d(58,`
            `),w(),d(59,`
            `),b(60,"a",15),d(61,`
              `),b(62,"span",5),d(63,"Contact"),w(),d(64," "),Q(65,"i",16),d(66,`
            `),w(),d(67,`
            `),b(68,"div",17),d(69,`
              `),b(70,"a",18),Q(71,"i",19),w(),d(72,`
              `),b(73,"a",20),Q(74,"i",21),w(),d(75,`
              `),b(76,"a",22),Q(77,"i",23),w(),d(78,`
            `),w(),d(79,`
          `),w(),d(80,`
          `),b(81,"div",24),d(82,`
            `),b(83,"div",25),d(84,`
              `),b(85,"div",26)(86,"span",5),d(87,"Fresh"),w(),b(88,"sup"),d(89,"+"),w()(),d(90,`
              `),b(91,"div",27),d(92,"Years Exp"),w(),d(93,`
            `),w(),d(94,`
            `),b(95,"div",25),d(96,`
              `),b(97,"div",26),d(98,"11"),b(99,"sup"),d(100,"+"),w()(),d(101,`
              `),b(102,"div",27),d(103,"Projects"),w(),d(104,`
            `),w(),d(105,`
            `),b(106,"div",25),d(107,`
              `),b(108,"div",26),d(109,"5"),b(110,"sup"),d(111,"+"),w()(),d(112,`
              `),b(113,"div",27),d(114,"Clients"),w(),d(115,`
            `),w(),d(116,`
          `),w(),d(117,`
        `),w(),d(118,`
        `),b(119,"div",28),d(120,`
          `),d(121,`
          `),b(122,"div",29),d(123,`
          `),w(),d(124,`

          `),d(125,`
          `),b(126,"app-card3d",30),d(127,`
          `),w(),d(128,`
        `),w(),d(129,`
      `),w(),d(130,`
    `),w()),t&2&&(Z(12),oe("appTranslate","about_status"),Z(7),oe("appTranslate","about_hi"),Z(3),oe("appTranslate","about_name"),Z(9),oe("appTranslate","about_quote"),Z(4),oe("appTranslateHtml","about_body"),Z(19),oe("appTranslate","btn_projects"),Z(8),oe("appTranslate","btn_contact"),Z(24),oe("appTranslate","stat_fresh_val"),Z(5),oe("appTranslate","stat_exp"),Z(11),oe("appTranslate","stat_projects"),Z(11),oe("appTranslate","stat_clients"))},dependencies:[Vt,Xt,nu],encapsulation:2})};var ru=class n{static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-skills-marquee"]],decls:111,vars:0,consts:[["dir","ltr",1,"marquee"],["aria-hidden","true",1,"marquee-track"],[1,"marquee-group"],[1,"marquee-item"],[1,"marquee-dot"],[1,"marquee-item","outline"],["aria-hidden","true",1,"marquee-group"]],template:function(t,i){t&1&&(d(0,"    "),Ae(1,"div",0),d(2,`
      `),Ae(3,"div",1),d(4,`
        `),d(5,`
        `),Ae(6,"div",2),d(7,`
          `),Ae(8,"span",3),d(9,"ASP.NET CORE"),De(),Be(10,"span",4),d(11,`
          `),Ae(12,"span",5),d(13,"SQL SERVER"),De(),Be(14,"span",4),d(15,`
          `),Ae(16,"span",3),d(17,"DOCKER"),De(),Be(18,"span",4),d(19,`
          `),Ae(20,"span",5),d(21,"CLEAN ARCHITECTURE"),De(),Be(22,"span",4),d(23,`
          `),Ae(24,"span",3),d(25,"ENTITY FRAMEWORK"),De(),Be(26,"span",4),d(27,`
          `),Ae(28,"span",5),d(29,"REST APIs"),De(),Be(30,"span",4),d(31,`
          `),Ae(32,"span",3),d(33,"C#"),De(),Be(34,"span",4),d(35,`
          `),Ae(36,"span",5),d(37,"GITHUB"),De(),Be(38,"span",4),d(39,`
          `),Ae(40,"span",3),d(41,"MICROSERVICES"),De(),Be(42,"span",4),d(43,`
          `),Ae(44,"span",5),d(45,"REDIS"),De(),Be(46,"span",4),d(47,`
          `),Ae(48,"span",3),d(49,"POSTGRESQL"),De(),Be(50,"span",4),d(51,`
          `),Ae(52,"span",5),d(53,"WEB APIs"),De(),Be(54,"span",4),d(55,`
        `),De(),d(56,`
        `),d(57,`
        `),Ae(58,"div",6),d(59,`
          `),Ae(60,"span",3),d(61,"ASP.NET CORE"),De(),Be(62,"span",4),d(63,`
          `),Ae(64,"span",5),d(65,"SQL SERVER"),De(),Be(66,"span",4),d(67,`
          `),Ae(68,"span",3),d(69,"DOCKER"),De(),Be(70,"span",4),d(71,`
          `),Ae(72,"span",5),d(73,"CLEAN ARCHITECTURE"),De(),Be(74,"span",4),d(75,`
          `),Ae(76,"span",3),d(77,"ENTITY FRAMEWORK"),De(),Be(78,"span",4),d(79,`
          `),Ae(80,"span",5),d(81,"REST APIs"),De(),Be(82,"span",4),d(83,`
          `),Ae(84,"span",3),d(85,"C#"),De(),Be(86,"span",4),d(87,`
          `),Ae(88,"span",5),d(89,"GITHUB"),De(),Be(90,"span",4),d(91,`
          `),Ae(92,"span",3),d(93,"MICROSERVICES"),De(),Be(94,"span",4),d(95,`
          `),Ae(96,"span",5),d(97,"REDIS"),De(),Be(98,"span",4),d(99,`
          `),Ae(100,"span",3),d(101,"POSTGRESQL"),De(),Be(102,"span",4),d(103,`
          `),Ae(104,"span",5),d(105,"WEB APIs"),De(),Be(106,"span",4),d(107,`
        `),De(),d(108,`
      `),De(),d(109,`
    `),De(),d(110,`
`))},encapsulation:2})};var ou=class n{static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-experience-section"]],decls:89,vars:14,consts:[["id","experience",1,"section"],[1,"work-head","reveal",2,"margin-bottom","40px"],[1,"work-title",3,"appTranslateHtml"],[1,"italic-accent"],[2,"display","flex","flex-direction","column","gap","24px"],[1,"service-card","exp-card","reveal-left",2,"width","100%","display","flex","flex-direction","column","align-items","flex-start","text-align","left","padding","32px","gap","16px"],[1,"service-card-spot"],[1,"service-card-ghost",2,"font-size","80px","top","-10px","right","20px"],[2,"display","flex","justify-content","space-between","width","100%","align-items","center","border-bottom","1px solid var(--line)","padding-bottom","16px"],[1,"exp-card-heading",2,"font-family","var(--display)","font-size","24px","font-weight","700","margin-bottom","4px",3,"appTranslate"],[2,"color","var(--accent)","font-family","var(--mono)","font-size","13px","text-transform","uppercase","letter-spacing","1px",3,"appTranslate"],[1,"exp-card-pill",3,"appTranslate"],[1,"exp-card-desc",2,"font-size","15px","line-height","1.6","margin","0","padding-top","8px",3,"appTranslate"],[1,"service-card","exp-card","reveal-right",2,"width","100%","display","flex","flex-direction","column","align-items","flex-start","text-align","left","padding","32px","gap","16px"],[1,"service-card-spot",2,"--spot-c","var(--accent-2)"],[2,"display","flex","justify-content","space-between","width","100%","align-items","center","border-bottom","1px solid var(--line)","padding-bottom","16px","flex-wrap","wrap","gap","16px"],["id","expFreelanceList",1,"exp-card-list",2,"font-size","15px","line-height","1.8","margin","0","padding-left","20px","list-style-type","disc","padding-top","8px","display","grid","gap","8px"],[3,"appTranslate"]],template:function(t,i){t&1&&(d(0,"    "),b(1,"section",0),d(2,`
      `),b(3,"div",1),d(4,`
        `),b(5,"div"),d(6,`
          `),b(7,"h2",2),d(8,"Professional "),b(9,"span",3),d(10,"experience."),w()(),d(11,`
        `),w(),d(12,`
      `),w(),d(13,`

      `),b(14,"div",4),d(15,`
        `),d(16,`
        `),b(17,"div",5),d(18,`
          `),Q(19,"div",6),d(20,`
          `),b(21,"div",7),d(22,"01"),w(),d(23,`

          `),b(24,"div",8),d(25,`
            `),b(26,"div"),d(27,`
              `),b(28,"h3",9),d(29,`
                DEPI - Digital Egypt Pioneers Initiative`),w(),d(30,`
              `),b(31,"div",10),d(32,`
                NXT Training Program`),w(),d(33,`
            `),w(),d(34,`
            `),b(35,"div",11),d(36,`
              Training`),w(),d(37,`
          `),w(),d(38,`

          `),b(39,"p",12),d(40,`
            Focused on practical backend projects, team workflows, and production-readiness practices within a
            structured professional environment.
          `),w(),d(41,`
        `),w(),d(42,`

        `),d(43,`
        `),b(44,"div",13),d(45,`
          `),Q(46,"div",14),d(47,`
          `),b(48,"div",7),d(49,"02"),w(),d(50,`

          `),b(51,"div",15),d(52,`
            `),b(53,"div"),d(54,`
              `),b(55,"h3",9),d(56,`
                Freelancer Backend Developer`),w(),d(57,`
              `),b(58,"div",10),d(59,`
                .NET Core & Reverse Engineering`),w(),d(60,`
            `),w(),d(61,`
            `),b(62,"div",11),d(63,`
              2026 - Present`),w(),d(64,`
          `),w(),d(65,`

          `),b(66,"ul",16),d(67,`
            `),b(68,"li",17),d(69,"Built and maintained robust REST APIs with ASP.NET Core for multiple freelance clients."),w(),d(70,`
            `),b(71,"li",17),d(72,"Designed and optimized SQL Server queries, schemas, and procedures for reliable production use."),w(),d(73,`
            `),b(74,"li",17),d(75,"Delivered modular backend code with clean architecture patterns and versioned releases."),w(),d(76,`
            `),b(77,"li",17),d(78,"Implemented complex business logic, strict data validation, and unified error handling."),w(),d(79,`
            `),b(80,"li",17),d(81,"Integrated backend APIs with dynamic front-end interfaces using HTML, CSS, and JavaScript."),w(),d(82,`
            `),b(83,"li",17),d(84,"Applied Docker concepts for containerized application environments and reliable deployment."),w(),d(85,`
          `),w(),d(86,`
        `),w(),d(87,`
      `),w(),d(88,`
    `),w()),t&2&&(Z(7),oe("appTranslateHtml","exp_title"),Z(21),oe("appTranslate","exp_c1_title"),Z(3),oe("appTranslate","exp_c1_sub"),Z(4),oe("appTranslate","exp_c1_tag"),Z(4),oe("appTranslate","exp_c1_desc"),Z(16),oe("appTranslate","exp_c2_title"),Z(3),oe("appTranslate","exp_c2_sub"),Z(4),oe("appTranslate","exp_c2_tag"),Z(6),oe("appTranslate","exp_b1"),Z(3),oe("appTranslate","exp_b2"),Z(3),oe("appTranslate","exp_b3"),Z(3),oe("appTranslate","exp_b4"),Z(3),oe("appTranslate","exp_b5"),Z(3),oe("appTranslate","exp_b6"))},dependencies:[Vt,Xt],encapsulation:2})};var su={email:"nancy.ahmed.abdelgawad@gmail.com",projects:[{title:"Cyber Security Company",desc:"A modern Cybersecurity website built with HTML, CSS, and JavaScript, featuring smooth animations, interactive UI, and a clean professional design that reflects advanced security technology.",image:"data/card1.png",fullDescription:"This Cyber Security Company landing page represents a modern and robust digital presence for a tech-focused firm. We prioritized a clean, professional dark mode aesthetic that inherently aligns with cybersecurity themes. The site utilizes advanced CSS animations, an interactive UI, and responsive design principles to ensure a premium user experience across all devices. The project involved creating complex grid layouts, integrating seamless scroll animations, and optimizing performance to ensure fast load times, reflecting the efficiency expected of a high-end security company.",features:["Interactive Dark Mode Interface tailored for the cybersecurity niche.","Smooth CSS Transitions and Scroll-triggered Reveal Animations.","Fully Responsive Grid Layout ensuring cross-device compatibility.","Semantic HTML structure for improved SEO and accessibility.","Optimized asset loading for high-performance rendering."],tags:["Cyber Security","Web","UI/UX","HTML/CSS"],category:"Site",live:"https://nancyahmedzzz.github.io/Cyber-Sec-Company/",i18n:{ar:{category:"\u0645\u0648\u0642\u0639 \u0648\u064A\u0628",desc:"\u0645\u0648\u0642\u0639 \u0648\u064A\u0628 \u062D\u062F\u064A\u062B \u0644\u0634\u0631\u0643\u0629 \u0623\u0645\u0646 \u0633\u064A\u0628\u0631\u0627\u0646\u064A \u0645\u0637\u0648\u0651\u0631 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 HTML \u0648 CSS \u0648 JavaScript\u060C \u064A\u062A\u0645\u064A\u0632 \u0628\u062D\u0631\u0643\u0627\u062A \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0633\u0644\u0633\u0629 \u0648\u062A\u0635\u0645\u064A\u0645 \u0639\u0635\u0631\u064A \u064A\u0639\u0643\u0633 \u062A\u0642\u0646\u064A\u0627\u062A \u0627\u0644\u062D\u0645\u0627\u064A\u0629 \u0627\u0644\u0645\u062A\u0642\u062F\u0645\u0629.",fullDescription:"\u062A\u0645\u062B\u0644 \u0635\u0641\u062D\u0629 \u0627\u0644\u0647\u0628\u0648\u0637 \u0644\u0634\u0631\u0643\u0629 \u0627\u0644\u0623\u0645\u0646 \u0627\u0644\u0633\u064A\u0628\u0631\u0627\u0646\u064A \u062D\u0636\u0648\u0631\u0627\u064B \u0631\u0642\u0645\u064A\u0627\u064B \u0642\u0648\u064A\u0627\u064B \u0648\u062D\u062F\u064A\u062B\u0627\u064B \u0644\u0634\u0631\u0643\u0629 \u062A\u0642\u0646\u064A\u0629 \u0645\u062A\u0642\u062F\u0645\u0629. \u0631\u0643\u0632\u0646\u0627 \u0639\u0644\u0649 \u062A\u0635\u0645\u064A\u0645 \u0627\u0644\u0648\u0636\u0639 \u0627\u0644\u0644\u064A\u0644\u064A \u0627\u0644\u0627\u062D\u062A\u0631\u0627\u0641\u064A \u0627\u0644\u0630\u064A \u064A\u0646\u0633\u062C\u0645 \u062A\u0645\u0627\u0645\u0627\u064B \u0645\u0639 \u0637\u0627\u0628\u0639 \u0627\u0644\u062D\u0645\u0627\u064A\u0629 \u0648\u0627\u0644\u0623\u0645\u0646 \u0627\u0644\u0631\u0642\u0645\u064A. \u064A\u0639\u062A\u0645\u062F \u0627\u0644\u0645\u0648\u0642\u0639 \u0639\u0644\u0649 \u062D\u0631\u0643\u0627\u062A CSS \u0645\u062A\u0637\u0648\u0631\u0629 \u0648\u0648\u0627\u062C\u0647\u0629 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0648\u0645\u0628\u0627\u062F\u0626 \u0627\u0644\u062A\u0635\u0645\u064A\u0645 \u0627\u0644\u0645\u062A\u062C\u0627\u0648\u0628 \u0644\u0636\u0645\u0627\u0646 \u062A\u062C\u0631\u0628\u0629 \u0645\u0633\u062A\u062E\u062F\u0645 \u0631\u0627\u0642\u064A\u0629 \u0639\u0644\u0649 \u0643\u0627\u0641\u0629 \u0627\u0644\u0623\u062C\u0647\u0632\u0629.",features:["\u0648\u0627\u062C\u0647\u0629 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0628\u0627\u0644\u0648\u0636\u0639 \u0627\u0644\u0644\u064A\u0644\u064A \u0645\u0635\u0645\u0645\u0629 \u062E\u0635\u064A\u0635\u0627\u064B \u0644\u0645\u062C\u0627\u0644 \u0627\u0644\u0623\u0645\u0646 \u0627\u0644\u0633\u064A\u0628\u0631\u0627\u0646\u064A.","\u062A\u0623\u062B\u064A\u0631\u0627\u062A \u0627\u0646\u062A\u0642\u0627\u0644\u064A\u0629 \u0648\u062D\u0631\u0643\u0627\u062A \u0638\u0647\u0648\u0631 \u0646\u0627\u0639\u0645\u0629 \u0645\u0639 \u0627\u0644\u062A\u0645\u0631\u064A\u0631.","\u062A\u0635\u0645\u064A\u0645 \u0634\u0628\u0643\u064A \u0645\u062A\u062C\u0627\u0648\u0628 \u0628\u0627\u0644\u0643\u0627\u0645\u0644 \u0644\u0636\u0645\u0627\u0646 \u0627\u0644\u062A\u0648\u0627\u0641\u0642 \u0645\u0639 \u0645\u062E\u062A\u0644\u0641 \u0627\u0644\u0634\u0627\u0634\u0627\u062A.","\u0628\u0646\u064A\u0629 HTML \u062F\u0644\u0627\u0644\u064A\u0629 \u0644\u062A\u062D\u0633\u064A\u0646 \u0645\u062D\u0631\u0643\u0627\u062A \u0627\u0644\u0628\u062D\u062B \u0648\u0633\u0647\u0648\u0644\u0629 \u0627\u0644\u0648\u0635\u0648\u0644.","\u062A\u062D\u0633\u064A\u0646 \u0633\u0631\u0639\u0629 \u062A\u062D\u0645\u064A\u0644 \u0627\u0644\u0645\u0648\u0627\u0631\u062F \u0644\u062A\u062D\u0642\u064A\u0642 \u0623\u0639\u0644\u0649 \u0623\u062F\u0627\u0621 \u0648\u0633\u0631\u0639\u0629 \u0627\u0633\u062A\u062C\u0627\u0628\u0629."],tags:["\u0627\u0644\u0623\u0645\u0646 \u0627\u0644\u0633\u064A\u0628\u0631\u0627\u0646\u064A","\u0648\u064A\u0628","UI/UX","HTML/CSS"]},de:{category:"Webseite",desc:"Eine moderne Cybersecurity-Webseite, entwickelt mit HTML, CSS und JavaScript, mit fl\xFCssigen Animationen und einer professionellen UI f\xFCr fortschrittliche Sicherheitstechnologien.",fullDescription:"Diese Landingpage f\xFCr ein Cybersecurity-Unternehmen bietet einen modernen, vertrauenserweckenden digitalen Auftritt. Der Fokus lag auf einer professionellen Dark-Mode-\xC4sthetik, die ideal zu Sicherheitsthemen passt. Die Seite nutzt moderne CSS-Animationen, eine interaktive Benutzeroberfl\xE4che und responsive Gestaltungsprinzipien f\xFCr ein erstklassiges Nutzungserlebnis.",features:["Interaktives Dark-Mode-Interface, ma\xDFgeschneidert f\xFCr Cybersecurity.","Fl\xFCssige CSS-\xDCberg\xE4nge und scroll-basierte Einblendanimationen.","Vollst\xE4ndig responsives Grid-Layout f\xFCr alle Bildschirmgr\xF6\xDFen.","Semantische HTML-Struktur f\xFCr SEO und Barrierefreiheit.","Optimierte Ladezeiten f\xFCr schnelle Rendering-Performance."],tags:["Cyber Security","Web","UI/UX","HTML/CSS"]}}},{title:"E L I T E",desc:"A modern perfume store website built with HTML, CSS, and JavaScript, featuring elegant design, smooth animations, and a responsive layout to showcase fragrances in a premium and visually appealing way.",image:"data/card2.png",fullDescription:"E L I T E is a premium perfume e-commerce storefront designed to evoke a sense of luxury and sophistication. The design focuses on elegance, using high-end typography, seamless micro-animations, and a minimalist color palette that allows the products to stand out. It provides an immersive shopping experience highlighting the fragrance collections through interactive product galleries and a streamlined user journey, from browsing to the checkout interface.",features:["Premium E-Commerce Interface with a focus on luxury aesthetics.","Elegant Typography & Custom Color Palette matching the brand identity.","Smooth Product Hover Animations to increase user engagement.","Responsive Shopping Layout adapted perfectly for mobile users.","Interactive product gallery and dynamic pricing displays."],tags:["E-Commerce","E L I T E","Web","JavaScript"],category:"Site",live:"https://nancyahmedzzz.github.io/E-L-I-T-E/",i18n:{ar:{category:"\u0645\u0648\u0642\u0639 \u0648\u064A\u0628",desc:"\u0645\u062A\u062C\u0631 \u0639\u0637\u0648\u0631 \u0641\u0627\u062E\u0631 \u0645\u0637\u0648\u0651\u0631 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 HTML \u0648 CSS \u0648 JavaScript\u060C \u064A\u062A\u0645\u064A\u0632 \u0628\u062A\u0635\u0645\u064A\u0645 \u0623\u0646\u064A\u0642 \u0648\u062D\u0631\u0643\u0627\u062A \u0646\u0627\u0639\u0645\u0629 \u0644\u0639\u0631\u0636 \u0627\u0644\u0639\u0637\u0648\u0631 \u0628\u0623\u0633\u0644\u0648\u0628 \u0631\u0627\u0642\u064D \u0648\u062C\u0630\u0627\u0628.",fullDescription:"\u064A\u0639\u062F \u0645\u062A\u062C\u0631 E L I T E \u0645\u0646\u0635\u0629 \u062A\u062C\u0627\u0631\u0629 \u0625\u0644\u0643\u062A\u0631\u0648\u0646\u064A\u0629 \u0641\u0627\u062E\u0631\u0629 \u0635\u064F\u0645\u0645\u062A \u0644\u062A\u0639\u0643\u0633 \u0623\u0631\u0642\u0649 \u0645\u0639\u0627\u064A\u064A\u0631 \u0627\u0644\u0623\u0646\u0627\u0642\u0629 \u0648\u0627\u0644\u062C\u0627\u0630\u0628\u064A\u0629. \u064A\u0631\u062A\u0643\u0632 \u0627\u0644\u062A\u0635\u0645\u064A\u0645 \u0639\u0644\u0649 \u0627\u0633\u062A\u062E\u062F\u0627\u0645 \u062E\u0637\u0648\u0637 \u0637\u0628\u0627\u0639\u064A\u0629 \u0645\u0645\u064A\u0632\u0629 \u0648\u062D\u0631\u0643\u0627\u062A \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u062F\u0642\u064A\u0642\u0629 \u0645\u0639 \u0644\u0648\u062D\u0629 \u0623\u0644\u0648\u0627\u0646 \u0647\u0627\u062F\u0626\u0629 \u062A\u0628\u0631\u0632 \u062C\u0645\u0627\u0644 \u0632\u062C\u0627\u062C\u0627\u062A \u0627\u0644\u0639\u0637\u0648\u0631\u060C \u0645\u0642\u062F\u0645\u0627\u064B \u062A\u062C\u0631\u0628\u0629 \u062A\u0633\u0648\u0642 \u063A\u0627\u0645\u0631\u0629 \u062A\u0628\u062F\u0623 \u0645\u0646 \u0627\u0633\u062A\u0639\u0631\u0627\u0636 \u0627\u0644\u062A\u0634\u0643\u064A\u0644\u0627\u062A \u062D\u062A\u0649 \u0625\u062A\u0645\u0627\u0645 \u0627\u0644\u0637\u0644\u0628.",features:["\u0648\u0627\u062C\u0647\u0629 \u062A\u062C\u0627\u0631\u0629 \u0625\u0644\u0643\u062A\u0631\u0648\u0646\u064A\u0629 \u0641\u0627\u062E\u0631\u0629 \u062A\u0631\u0643\u0632 \u0639\u0644\u0649 \u0623\u062F\u0642 \u0627\u0644\u062A\u0641\u0627\u0635\u064A\u0644 \u0627\u0644\u062C\u0645\u0627\u0644\u064A\u0629.","\u062E\u0637\u0648\u0637 \u0631\u0627\u0642\u064A\u0629 \u0648\u0644\u0648\u062D\u0629 \u0623\u0644\u0648\u0627\u0646 \u0645\u062E\u0635\u0635\u0629 \u062A\u0639\u0643\u0633 \u0647\u0648\u064A\u0629 \u0627\u0644\u0639\u0644\u0627\u0645\u0629 \u0627\u0644\u062A\u062C\u0627\u0631\u064A\u0629.","\u062D\u0631\u0643\u0627\u062A \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0633\u0644\u0633\u0629 \u0639\u0646\u062F \u062A\u0645\u0631\u064A\u0631 \u0627\u0644\u0645\u0624\u0634\u0631 \u0644\u0632\u064A\u0627\u062F\u0629 \u062A\u0641\u0627\u0639\u0644 \u0627\u0644\u0632\u0648\u0627\u0631.","\u062A\u0635\u0645\u064A\u0645 \u0645\u062A\u062C\u0627\u0648\u0628 \u0628\u0627\u0644\u0643\u0627\u0645\u0644 \u0648\u0645\u062A\u0648\u0627\u0641\u0642 \u0628\u062F\u0642\u0629 \u0645\u0639 \u0645\u0633\u062A\u062E\u062F\u0645\u064A \u0627\u0644\u0647\u0648\u0627\u062A\u0641.","\u0645\u0639\u0631\u0636 \u0645\u0646\u062A\u062C\u0627\u062A \u062A\u0641\u0627\u0639\u0644\u064A \u0645\u0639 \u0639\u0631\u0636 \u062F\u064A\u0646\u0627\u0645\u064A\u0643\u064A \u0644\u0623\u0633\u0639\u0627\u0631 \u0627\u0644\u0639\u0637\u0648\u0631."],tags:["\u062A\u062C\u0627\u0631\u0629 \u0625\u0644\u0643\u062A\u0631\u0648\u0646\u064A\u0629","E L I T E","\u0648\u064A\u0628","JavaScript"]},de:{category:"Webseite",desc:"Ein moderner Online-Shop f\xFCr Parfums mit HTML, CSS und JavaScript, der D\xFCfte durch elegantes Design und fl\xFCssige Interaktionen exklusiv pr\xE4sentiert.",fullDescription:"E L I T E ist eine exklusive E-Commerce-Plattform f\xFCr Luxusparfums, die Hochwertigkeit und Stil vermittelt. Das Design setzt auf elegante Typografie, subtile Mikro-Animationen und eine reduzierte Farbpalette, die Produkte optimal in Szene setzt. Besucher genie\xDFen ein intuitives Einkaufserlebnis von der Produktgalerie bis zum Checkout.",features:["Premium-E-Commerce-Interface mit Fokus auf Luxus-\xC4sthetik.","Elegante Typografie und ein abgestimmtes Farbschema f\xFCr die Markenidentit\xE4t.","Sanfte Hover-Animationen zur Steigerung der Nutzerinteraktion.","Responsives Shopping-Layout, optimiert f\xFCr Mobilger\xE4te.","Interaktive Produktgalerie mit dynamischer Preisanzeige."],tags:["E-Commerce","E L I T E","Web","JavaScript"]}}},{title:"Travel Company",desc:"A modern travel company website built with HTML, CSS, and JavaScript, featuring engaging animations, interactive tour showcases, and a responsive design to provide a seamless and visually appealing user experience for exploring travel destinations.",image:"data/card3.png",fullDescription:"This Travel Company website offers an engaging visual journey designed to inspire wanderlust and drive tour bookings. It features an interactive destination showcase, breathtaking full-screen imagery, and smooth parallax-style scrolling. The highly responsive layout ensures a seamless exploration experience across all devices, with intuitive navigation menus and clear calls-to-action placed strategically throughout the user's journey.",features:["Interactive Destination Showcases with dynamic filtering.","Engaging Scroll Animations and parallax visual effects.","Responsive Booking Interface with clear call-to-action styling.","High-Quality Imagery Grid optimized for fast loading.","Custom interactive map integrations for tour routing."],tags:["Travel","Web","Frontend","Animations"],category:"Site",live:"https://nancyahmedzzz.github.io/Travel-Company/",i18n:{ar:{category:"\u0645\u0648\u0642\u0639 \u0648\u064A\u0628",desc:"\u0645\u0648\u0642\u0639 \u0633\u064A\u0627\u062D\u064A \u0639\u0635\u0631\u064A \u0645\u0637\u0648\u0651\u0631 \u0628\u0640 HTML \u0648 CSS \u0648 JavaScript\u060C \u064A\u062D\u062A\u0648\u064A \u0639\u0644\u0649 \u062D\u0631\u0643\u0627\u062A \u0645\u0634\u0648\u0642\u0629 \u0648\u0639\u0631\u0648\u0636 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0644\u0644\u0631\u062D\u0644\u0627\u062A \u0644\u0627\u0643\u062A\u0634\u0627\u0641 \u0627\u0644\u0648\u062C\u0647\u0627\u062A \u0627\u0644\u0633\u064A\u0627\u062D\u064A\u0629 \u0628\u0633\u0647\u0648\u0644\u0629.",fullDescription:"\u064A\u0642\u062F\u0645 \u0647\u0630\u0627 \u0627\u0644\u0645\u0648\u0642\u0639 \u0644\u0634\u0631\u0643\u0629 \u0627\u0644\u0633\u064A\u0627\u062D\u0629 \u0648\u0627\u0644\u0633\u0641\u0631 \u0631\u062D\u0644\u0629 \u0628\u0635\u0631\u064A\u0629 \u0645\u0644\u0647\u0645\u0629 \u062A\u062D\u0641\u0632 \u0639\u0644\u0649 \u0627\u0644\u0633\u0641\u0631 \u0648\u062A\u0633\u0647\u0644 \u062D\u062C\u0632 \u0627\u0644\u0631\u062D\u0644\u0627\u062A \u0648\u0627\u0644\u0628\u0631\u0627\u0645\u062C \u0627\u0644\u0633\u064A\u0627\u062D\u064A\u0629. \u064A\u062A\u064A\u062D \u0627\u0644\u0645\u0648\u0642\u0639 \u0627\u0633\u062A\u0643\u0634\u0627\u0641 \u0627\u0644\u0648\u062C\u0647\u0627\u062A \u0628\u0635\u0648\u0631 \u062C\u0630\u0627\u0628\u0629 \u0648\u062A\u0623\u062B\u064A\u0631\u0627\u062A \u062A\u0645\u0631\u064A\u0631 \u0628\u0627\u0631\u0627\u0644\u0627\u0643\u0633 \u0633\u0644\u0633\u0629\u060C \u0645\u0639 \u062A\u0635\u0645\u064A\u0645 \u0645\u062A\u062C\u0627\u0648\u0628 \u0648\u0642\u0648\u0627\u0626\u0645 \u062A\u0646\u0642\u0644 \u0648\u0627\u0636\u062D\u0629 \u062A\u0631\u0634\u062F \u0627\u0644\u0632\u0627\u0626\u0631 \u062E\u0637\u0648\u0629 \u0628\u062E\u0637\u0648\u0629.",features:["\u0639\u0631\u0636 \u062A\u0641\u0627\u0639\u0644\u064A \u0644\u0644\u0648\u062C\u0647\u0627\u062A \u0627\u0644\u0633\u064A\u0627\u062D\u064A\u0629 \u0645\u0639 \u0623\u062F\u0648\u0627\u062A \u062A\u0635\u0641\u064A\u0629 \u0630\u0643\u064A\u0629.","\u062A\u0623\u062B\u064A\u0631\u0627\u062A \u062D\u0631\u0643\u0629 \u0645\u0645\u062A\u0639\u0629 \u0645\u0639 \u0627\u0644\u062A\u0645\u0631\u064A\u0631 \u0648\u062A\u0642\u0646\u064A\u0629 \u0627\u0644\u0628\u0627\u0631\u0627\u0644\u0627\u0643\u0633.","\u0648\u0627\u062C\u0647\u0629 \u062D\u062C\u0632 \u0633\u0647\u0644\u0629 \u0627\u0644\u0627\u0633\u062A\u062E\u062F\u0627\u0645 \u0645\u0639 \u0623\u0632\u0631\u0627\u0631 \u062F\u0639\u0648\u0629 \u0644\u0627\u062A\u062E\u0627\u0630 \u0625\u062C\u0631\u0627\u0621 \u0648\u0627\u0636\u062D\u0629.","\u0645\u0639\u0631\u0636 \u0635\u0648\u0631 \u0639\u0627\u0644\u064A \u0627\u0644\u062F\u0642\u0629 \u0645\u064F\u062D\u0633\u0651\u0646 \u0644\u0644\u062A\u062D\u0645\u064A\u0644 \u0627\u0644\u0633\u0631\u064A\u0639.","\u062E\u0631\u0627\u0626\u0637 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0645\u062E\u0635\u0635\u0629 \u0644\u062A\u0648\u0636\u064A\u062D \u0645\u0633\u0627\u0631\u0627\u062A \u0627\u0644\u0631\u062D\u0644\u0627\u062A \u0627\u0644\u0633\u064A\u0627\u062D\u064A\u0629."],tags:["\u0633\u064A\u0627\u062D\u0629 \u0648\u0633\u0641\u0631","\u0648\u064A\u0628","\u0641\u0631\u0648\u0646\u062A \u0625\u0646\u062F","\u062D\u0631\u0643\u0627\u062A \u062A\u0641\u0627\u0639\u0644\u064A\u0629"]},de:{category:"Webseite",desc:"Eine moderne Webseite f\xFCr ein Reiseunternehmen mit HTML, CSS und JavaScript, die Reiseziele durch interaktive Touren und lebendige Animationen erlebbar macht.",fullDescription:"Diese Touristik-Webseite nimmt Besucher mit auf eine visuelle Entdeckungsreise und f\xF6rdert Buchungsanfragen. Sie verbindet interaktive Zielgebietspr\xE4sentationen, gro\xDFformatige Bildwelten und Parallax-Scrolling mit einer voll responsiven Navigation auf allen Endger\xE4ten.",features:["Interaktive Pr\xE4sentation von Reisezielen mit dynamischer Filterung.","Fesselnde Scroll-Animationen und visuelle Parallax-Effekte.","Responsives Buchungsinterface mit klaren Call-to-Actions.","Hochaufl\xF6sendes Bilder-Grid, optimiert f\xFCr schnelle Ladezeiten.","Individuelle Karteneinbindung zur Anzeige von Reiserouten."],tags:["Reisen","Web","Frontend","Animationen"]}}},{title:"Accounting Company",desc:"A professional accounting company website built with HTML, CSS, and JavaScript, featuring clean design, smooth animations, and a responsive layout to showcase services, expertise, and financial solutions in a modern, user-friendly way.",image:"data/card4.png",fullDescription:"Designed for a professional financial services firm, this accounting company website emphasizes trust, clarity, and modern corporate design. It presents complex financial services, tax solutions, and consulting offerings in an accessible and responsive manner. The site features clean typography, well-structured content grids, and clear contact funnels designed to convert corporate visitors into leads.",features:["Professional Corporate Design focusing on trust and clarity.","Clear Service Presentations using structured CSS grids.","Smooth Content Reveal Animations to guide the reader's eye.","Responsive and Accessible Layout compliant with web standards.","Integrated dynamic contact forms with input validation."],tags:["Corporate","Accounting","Web","UI Design"],category:"Site",live:"https://nancyahmedzzz.github.io/Accounting-Company/",i18n:{ar:{category:"\u0645\u0648\u0642\u0639 \u0648\u064A\u0628",desc:"\u0645\u0648\u0642\u0639 \u0627\u062D\u062A\u0631\u0627\u0641\u064A \u0644\u0634\u0631\u0643\u0629 \u0645\u062D\u0627\u0633\u0628\u0629 \u0648\u0627\u0633\u062A\u0634\u0627\u0631\u0627\u062A \u0645\u0627\u0644\u064A\u0629 \u0628\u0640 HTML \u0648 CSS \u0648 JavaScript\u060C \u064A\u0628\u0631\u0632 \u0627\u0644\u062E\u062F\u0645\u0627\u062A \u0648\u0627\u0644\u062D\u0644\u0648\u0644 \u0627\u0644\u0645\u0627\u0644\u064A\u0629 \u0628\u0623\u0633\u0644\u0648\u0628 \u0639\u0635\u0631\u064A \u0648\u0645\u0648\u062B\u0648\u0642.",fullDescription:"\u0635\u064F\u0645\u0645 \u0647\u0630\u0627 \u0627\u0644\u0645\u0648\u0642\u0639 \u0644\u0634\u0631\u0643\u0629 \u062E\u062F\u0645\u0627\u062A \u0648\u0627\u0633\u062A\u0634\u0627\u0631\u0627\u062A \u0645\u0627\u0644\u064A\u0629 \u0648\u0645\u062D\u0627\u0633\u0628\u064A\u0629 \u0644\u064A\u0628\u0631\u0632 \u0645\u0639\u0627\u0646\u064A \u0627\u0644\u062B\u0642\u0629 \u0648\u0627\u0644\u0634\u0641\u0627\u0641\u064A\u0629. \u064A\u0633\u062A\u0639\u0631\u0636 \u0627\u0644\u0645\u0648\u0642\u0639 \u0627\u0644\u062E\u062F\u0645\u0627\u062A \u0627\u0644\u0636\u0631\u064A\u0628\u064A\u0629 \u0648\u0627\u0644\u0645\u0627\u0644\u064A\u0629 \u0627\u0644\u0645\u0639\u0642\u062F\u0629 \u0628\u0623\u0633\u0644\u0648\u0628 \u0645\u0628\u0633\u0637 \u0648\u0645\u0646\u0638\u0645\u060C \u0645\u0639 \u062E\u0637\u0648\u0637 \u0648\u0627\u0636\u062D\u0629 \u0648\u062A\u0648\u0632\u064A\u0639 \u0645\u062A\u0646\u0627\u0633\u0642 \u0644\u0644\u0645\u0639\u0644\u0648\u0645\u0627\u062A \u0648\u0646\u0645\u0627\u0630\u062C \u062A\u0648\u0627\u0635\u0644 \u0645\u0628\u0627\u0634\u0631\u0629 \u0644\u062A\u062D\u0648\u064A\u0644 \u0627\u0644\u0632\u0648\u0627\u0631 \u0625\u0644\u0649 \u0639\u0645\u0644\u0627\u0621 \u062F\u0627\u0626\u0645\u064A\u0646.",features:["\u062A\u0635\u0645\u064A\u0645 \u0645\u0624\u0633\u0633\u064A \u0627\u062D\u062A\u0631\u0627\u0641\u064A \u064A\u0631\u0643\u0632 \u0639\u0644\u0649 \u0628\u0646\u0627\u0621 \u0627\u0644\u062B\u0642\u0629 \u0648\u0627\u0644\u0648\u0636\u0648\u062D.","\u0639\u0631\u0636 \u0645\u0646\u0638\u0645 \u0644\u0644\u062E\u062F\u0645\u0627\u062A \u0648\u0627\u0644\u0627\u0633\u062A\u0634\u0627\u0631\u0627\u062A \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 \u0634\u0628\u0643\u0627\u062A CSS \u0645\u062A\u0642\u062F\u0645\u0629.","\u062D\u0631\u0643\u0627\u062A \u0638\u0647\u0648\u0631 \u0646\u0627\u0639\u0645\u0629 \u0644\u0644\u0645\u062D\u062A\u0648\u0649 \u0644\u0633\u0647\u0648\u0644\u0629 \u0627\u0644\u0642\u0631\u0627\u0621\u0629 \u0648\u0627\u0644\u062A\u0635\u0641\u062D.","\u0648\u0627\u062C\u0647\u0629 \u0645\u062A\u062C\u0627\u0648\u0628\u0629 \u0628\u0627\u0644\u0643\u0627\u0645\u0644 \u0648\u0645\u062A\u0648\u0627\u0641\u0642\u0629 \u0645\u0639 \u0645\u0639\u0627\u064A\u064A\u0631 \u0627\u0644\u0648\u064A\u0628 \u0627\u0644\u0642\u064A\u0627\u0633\u064A\u0629.","\u0646\u0645\u0627\u0630\u062C \u062A\u0648\u0627\u0635\u0644 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0645\u0632\u0648\u062F\u0629 \u0628\u0627\u0644\u062A\u062D\u0642\u0642 \u0627\u0644\u0641\u0648\u0631\u064A \u0645\u0646 \u0635\u062D\u0629 \u0627\u0644\u0628\u064A\u0627\u0646\u0627\u062A."],tags:["\u0634\u0631\u0643\u0627\u062A","\u0645\u062D\u0627\u0633\u0628\u0629","\u0648\u064A\u0628","\u062A\u0635\u0645\u064A\u0645 \u0648\u0627\u062C\u0647\u0627\u062A"]},de:{category:"Webseite",desc:"Eine professionelle Unternehmenswebseite f\xFCr eine Wirtschaftspr\xFCfungs- und Steuerberatungsgesellschaft, umgesetzt mit HTML, CSS und JavaScript.",fullDescription:"Konzipiert f\xFCr ein Finanzdienstleistungsunternehmen vermittelt dieser Webauftritt Seriosit\xE4t, Klarheit und Verl\xE4sslichkeit. Komplexe steuerliche und buchhalterische Leistungen werden transparent strukturiert dargeboten, unterst\xFCtzt von klarer Typografie und gezielten Kontaktm\xF6glichkeiten.",features:["Professionelles Corporate Design mit Fokus auf Vertrauen und Klarheit.","Strukturierte Leistungs\xFCbersicht mit modernen CSS-Grids.","Fl\xFCssige Einblendeffekte zur optimalen Lesef\xFChrung.","Responsives, zug\xE4ngliches Layout nach aktuellen Webstandards.","Integrierte Kontaktformulare mit Validierung der Eingaben."],tags:["Unternehmen","Buchhaltung","Web","UI-Design"]}}},{title:"Choose your Car with US",desc:"A modern car dealership website built with HTML, CSS, and JavaScript, featuring sleek design, smooth animations, and a responsive layout to showcase vehicles, highlight features, and provide an engaging browsing experience for car buyers.",image:"data/card5.png",fullDescription:"A dynamic car dealership platform designed to showcase luxury and standard vehicles beautifully. The site includes sleek vehicle listings, detailed feature highlights, and a smooth, modern interface that makes browsing for a new car an exciting digital experience. It incorporates advanced DOM manipulation to filter cars by brand, price, and category in real-time without page reloads.",features:["Dynamic Vehicle Showcases with multi-angle image galleries.","Sleek Automotive Design Theme utilizing glassmorphism.","Interactive Browsing Experience with real-time JS filtering.","Responsive Grid Layout that scales flawlessly to mobile devices.","Custom-built specification tables for individual car models."],tags:["Automotive","Web","JavaScript DOM"],category:"Site",live:"https://nancyahmedzzz.github.io/Choose-your-Own-Car-with-US-Now-/",i18n:{ar:{category:"\u0645\u0648\u0642\u0639 \u0648\u064A\u0628",desc:"\u0645\u0646\u0635\u0629 \u062D\u062F\u064A\u062B\u0629 \u0644\u0645\u0639\u0631\u0636 \u0633\u064A\u0627\u0631\u0627\u062A \u0628\u0640 HTML \u0648 CSS \u0648 JavaScript\u060C \u062A\u062A\u064A\u062D \u0627\u0633\u062A\u0639\u0631\u0627\u0636 \u0627\u0644\u0633\u064A\u0627\u0631\u0627\u062A \u0648\u0645\u0645\u064A\u0632\u0627\u062A\u0647\u0627 \u0648\u062A\u0648\u0641\u0631 \u062A\u062C\u0631\u0628\u0629 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0645\u0645\u062A\u0639\u0629 \u0644\u0644\u0645\u0634\u062A\u0631\u064A\u0646.",fullDescription:"\u0645\u0646\u0635\u0629 \u062F\u064A\u0646\u0627\u0645\u064A\u0643\u064A\u0629 \u0644\u0645\u0639\u0631\u0636 \u0633\u064A\u0627\u0631\u0627\u062A \u062A\u062A\u064A\u062D \u0639\u0631\u0636 \u0627\u0644\u0633\u064A\u0627\u0631\u0627\u062A \u0627\u0644\u0641\u0627\u062E\u0631\u0629 \u0648\u0627\u0644\u0639\u0627\u0626\u0644\u064A\u0629 \u0628\u0623\u0628\u0647\u0649 \u0635\u0648\u0631\u0629. \u062A\u0636\u0645 \u0627\u0644\u0645\u0646\u0635\u0629 \u0628\u0637\u0627\u0642\u0627\u062A \u0633\u064A\u0627\u0631\u0627\u062A \u062A\u0641\u0635\u064A\u0644\u064A\u0629\u060C \u0648\u0625\u0628\u0631\u0627\u0632\u0627\u064B \u0644\u0644\u0645\u0648\u0627\u0635\u0641\u0627\u062A \u0627\u0644\u0641\u0646\u064A\u0629\u060C \u0648\u062A\u0635\u0641\u064A\u0629 \u0645\u0628\u0627\u0634\u0631\u0629 \u0639\u0628\u0631 JavaScript \u062D\u0633\u0628 \u0627\u0644\u0641\u0626\u0629 \u0648\u0627\u0644\u0633\u0639\u0631 \u0648\u0627\u0644\u0634\u0631\u0643\u0629 \u0627\u0644\u0645\u0635\u0646\u0639\u0629 \u062F\u0648\u0646 \u0627\u0644\u062D\u0627\u062C\u0629 \u0644\u0625\u0639\u0627\u062F\u0629 \u062A\u062D\u0645\u064A\u0644 \u0627\u0644\u0635\u0641\u062D\u0629.",features:["\u0645\u0639\u0631\u0636 \u0633\u064A\u0627\u0631\u0627\u062A \u062A\u0641\u0627\u0639\u0644\u064A \u064A\u0636\u0645 \u0635\u0648\u0631\u0627\u064B \u0648\u0645\u0639\u0627\u064A\u0646\u0627\u062A \u0645\u0646 \u0632\u0648\u0627\u064A\u0627 \u0645\u062A\u0639\u062F\u062F\u0629.","\u062A\u0635\u0645\u064A\u0645 \u0639\u0635\u0631\u064A \u0645\u0633\u062A\u0648\u062D\u0649 \u0645\u0646 \u0639\u0627\u0644\u0645 \u0627\u0644\u0633\u064A\u0627\u0631\u0627\u062A \u0645\u0639 \u0644\u0645\u0633\u0627\u062A \u0632\u062C\u0627\u062C\u064A\u0629 \u0623\u0646\u064A\u0642\u0629.","\u062A\u062C\u0631\u0628\u0629 \u062A\u0635\u0641\u062D \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0645\u0639 \u062A\u0635\u0641\u064A\u0629 \u0641\u0648\u0631\u064A\u0629 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 JavaScript.","\u062A\u0635\u0645\u064A\u0645 \u0634\u0628\u0643\u064A \u0645\u062A\u062C\u0627\u0648\u0628 \u064A\u062A\u0643\u064A\u0641 \u062A\u0644\u0642\u0627\u0626\u064A\u0627\u064B \u0645\u0639 \u0627\u0644\u0647\u0648\u0627\u062A\u0641 \u0627\u0644\u0630\u0643\u064A\u0629.","\u062C\u062F\u0627\u0648\u0644 \u0645\u0648\u0627\u0635\u0641\u0627\u062A \u062A\u0641\u0635\u064A\u0644\u064A\u0629 \u0645\u062E\u0635\u0635\u0629 \u0644\u0643\u0644 \u0645\u0648\u062F\u064A\u0644 \u0633\u064A\u0627\u0631\u0629."],tags:["\u0633\u064A\u0627\u0631\u0627\u062A","\u0648\u064A\u0628","JavaScript DOM"]},de:{category:"Webseite",desc:"Ein moderner Webauftritt f\xFCr ein Autohaus mit HTML, CSS und JavaScript, der Fahrzeuge mit dynamischen Filtern und Spezifikationstabellen ansprechend vorstellt.",fullDescription:"Diese interaktive Plattform f\xFCr den Fahrzeughandel pr\xE4sentiert Neu- und Gebrauchtwagen mit hoher Detailtiefe. Sie bietet eine dynamische Filterung \xFCber JavaScript-DOM-Manipulation nach Marke, Preis und Fahrzeugklasse in Echtzeit.",features:["Dynamische Fahrzeugpr\xE4sentation mit Bildergalerien aus mehreren Blickwinkeln.","Edles Automobil-Design mit modernen Glassmorphism-Elementen.","Interaktives Browsing mit Echtzeit-Filterung \xFCber JavaScript DOM.","Responsives Grid-Layout, das sich ideal an Mobilger\xE4te anpasst.","Ma\xDFgeschneiderte Tabellen f\xFCr technische Spezifikationen."],tags:["Automobil","Web","JavaScript DOM"]}}},{title:"NeuroCore Admin Dashboard",desc:"A hospital admin dashboard built with HTML, CSS, and JavaScript, designed for a neurology center. It features interactive charts, smooth animations, and a responsive layout, providing a clear and efficient interface for managing patients, appointments, and hospital data.",image:"data/card6.png",fullDescription:"NeuroCore is a comprehensive hospital administration dashboard tailored specifically for neurology centers and clinics. It provides complex data visualization, patient management tools, and appointment tracking in a unified, modern, and highly responsive interface. The dashboard architecture allows medical staff to rapidly access critical patient statistics, track daily KPIs, and manage hospital resources efficiently.",features:["Interactive Data Charts visualizing patient intake and resources.","Comprehensive Patient Management UI with search capabilities.","Responsive Dashboard Layout utilizing CSS Grid and Flexbox.","Smooth Component Animations for a less rigid administrative feel.","Modular widget system for customizing the admin view."],tags:["Dashboard","Healthcare","Data Viz"],category:"Dashboard",live:"https://nancyahmedzzz.github.io/NeuroCore-Admin-Dashboard/",i18n:{ar:{category:"\u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645",desc:"\u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645 \u0625\u062F\u0627\u0631\u064A\u0629 \u0644\u0645\u0631\u0643\u0632 \u0637\u0628 \u0648\u062C\u0631\u0627\u062D\u0629 \u0627\u0644\u0623\u0639\u0635\u0627\u0628 \u0628\u0640 HTML \u0648 CSS \u0648 JavaScript\u060C \u062A\u0634\u0645\u0644 \u0631\u0633\u0648\u0645\u0627\u064B \u0628\u064A\u0627\u0646\u064A\u0629 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0644\u0625\u062F\u0627\u0631\u0629 \u0627\u0644\u0645\u0631\u0636\u0649 \u0648\u0627\u0644\u0645\u0648\u0627\u0639\u064A\u062F \u0628\u0643\u0641\u0627\u0621\u0629.",fullDescription:"\u0646\u0638\u0627\u0645 NeuroCore \u064A\u0645\u062B\u0644 \u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645 \u0645\u062A\u0643\u0627\u0645\u0644\u0629 \u0645\u062E\u0635\u0635\u0629 \u0644\u0645\u0631\u0627\u0643\u0632 \u0648\u0639\u064A\u0627\u062F\u0627\u062A \u0627\u0644\u0623\u0639\u0635\u0627\u0628. \u064A\u0648\u0641\u0631 \u0627\u0644\u0646\u0638\u0627\u0645 \u062A\u0645\u062B\u064A\u0644\u0627\u064B \u0628\u064A\u0627\u0646\u064A\u0627\u064B \u0645\u062A\u0642\u062F\u0645\u0627\u064B \u0644\u0644\u0628\u064A\u0627\u0646\u0627\u062A \u0627\u0644\u0637\u0628\u064A\u0629\u060C \u0648\u0623\u062F\u0648\u0627\u062A \u0644\u0625\u062F\u0627\u0631\u0629 \u0633\u062C\u0644\u0627\u062A \u0627\u0644\u0645\u0631\u0636\u0649 \u0648\u0645\u062A\u0627\u0628\u0639\u0629 \u0627\u0644\u0645\u0648\u0627\u0639\u064A\u062F \u0641\u064A \u0648\u0627\u062C\u0647\u0629 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0641\u0627\u0626\u0642\u0629 \u0627\u0644\u0633\u0631\u0639\u0629 \u0648\u0627\u0644\u0627\u0633\u062A\u062C\u0627\u0628\u0629 \u062A\u0633\u0627\u0639\u062F \u0627\u0644\u0637\u0627\u0642\u0645 \u0627\u0644\u0637\u0628\u064A \u0639\u0644\u0649 \u0627\u062A\u062E\u0627\u0630 \u0627\u0644\u0642\u0631\u0627\u0631\u0627\u062A \u0627\u0644\u0633\u0644\u064A\u0645\u0629.",features:["\u0631\u0633\u0648\u0645 \u0628\u064A\u0627\u0646\u064A\u0629 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0644\u062A\u0635\u0648\u0631 \u0628\u064A\u0627\u0646\u0627\u062A \u0627\u0644\u0645\u0631\u0636\u0649 \u0648\u0627\u0644\u0645\u0648\u0627\u0631\u062F \u0627\u0644\u0637\u0628\u064A\u0629.","\u0648\u0627\u062C\u0647\u0629 \u0634\u0627\u0645\u0644\u0629 \u0644\u0625\u062F\u0627\u0631\u0629 \u0628\u064A\u0627\u0646\u0627\u062A \u0648\u0633\u062C\u0644\u0627\u062A \u0627\u0644\u0645\u0631\u0636\u0649 \u0645\u0639 \u0625\u0645\u0643\u0627\u0646\u064A\u0629 \u0627\u0644\u0628\u062D\u062B.","\u062A\u0635\u0645\u064A\u0645 \u0645\u062A\u062C\u0627\u0648\u0628 \u0648\u0645\u062A\u0646\u0627\u0633\u0642 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 CSS Grid \u0648 Flexbox.","\u062D\u0631\u0643\u0627\u062A \u0627\u0646\u062A\u0642\u0627\u0644 \u0633\u0644\u0633\u0629 \u0644\u0639\u0646\u0627\u0635\u0631 \u0627\u0644\u0644\u0648\u062D\u0629 \u0644\u062A\u062C\u0631\u0628\u0629 \u0627\u0633\u062A\u062E\u062F\u0627\u0645 \u0645\u0631\u064A\u062D\u0629.","\u0646\u0638\u0627\u0645 \u0639\u0646\u0627\u0635\u0631 \u0648\u0648\u062D\u062F\u0627\u062A \u0642\u0627\u0628\u0644\u0629 \u0644\u0644\u062A\u062E\u0635\u064A\u0635 \u062D\u0633\u0628 \u0645\u062A\u0637\u0644\u0628\u0627\u062A \u0627\u0644\u0637\u0628\u064A\u0628 \u0648\u0627\u0644\u0625\u062F\u0627\u0631\u0629."],tags:["\u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645","\u0631\u0639\u0627\u064A\u0629 \u0635\u062D\u064A\u0629","\u062A\u0635\u0648\u0631 \u0627\u0644\u0628\u064A\u0627\u0646\u0627\u062A"]},de:{category:"Dashboard",desc:"Ein Verwaltungs-Dashboard f\xFCr ein Neurologiezentrum mit HTML, CSS und JavaScript, inklusive interaktiver Diagramme zur Patienten- und Terminverwaltung.",fullDescription:"NeuroCore ist ein ma\xDFgeschneidertes Administrations-Dashboard f\xFCr neurologische Fachkliniken. Es b\xFCndelt Patientenverwaltung, Terminplanung und klinische Kennzahlen in einer \xFCbersichtlichen, hochperformanten Oberfl\xE4che.",features:["Interaktive Datencharts zur Visualisierung von Patientendaten und Kapazit\xE4ten.","Umfassendes Patientenmanagement mit schneller Suchfunktion.","Responsives Dashboard-Layout auf Basis von CSS Grid und Flexbox.","Fl\xFCssige Komponenten-Animationen f\xFCr eine moderne Benutzeroberfl\xE4che.","Modulares Widget-System zur flexiblen Ansichtskonfiguration."],tags:["Dashboard","Gesundheitswesen","Datenvisualisierung"]}}},{title:"iStore Admin Dashboard",desc:"A modern electronics store dashboard built with HTML, CSS, and JavaScript, designed to manage laptops, smartphones, and iPhones. It features interactive charts, smooth animations, and a responsive layout for efficient tracking of products, sales, and inventory.",image:"data/card7.png",fullDescription:"The iStore Admin Dashboard offers a clean, analytics-driven interface for an electronics retail business. It streamlines inventory management, sales tracking, and product categorization within a modern administrative panel. The UI focuses on high readability of financial data, incorporating dynamic graphs to track monthly revenue and stock levels for high-end electronics like laptops and smartphones.",features:["Inventory and Sales Tracking integrated into a sleek interface.","Interactive Analytics Charts tracking revenue and stock trends.","Modern Retail Admin Interface with a dark-mode focused design.","Responsive Grid and Tables for complex data visualization.","Quick-action menus for adding or modifying electronic products."],tags:["Dashboard","E-Commerce Admin","Analytics"],category:"Dashboard",live:"https://nancyahmedzzz.github.io/iStore-Admin-Dashboard/",i18n:{ar:{category:"\u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645",desc:"\u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645 \u062D\u062F\u064A\u062B\u0629 \u0644\u0645\u062A\u062C\u0631 \u0625\u0644\u0643\u062A\u0631\u0648\u0646\u064A\u0627\u062A \u0628\u0640 HTML \u0648 CSS \u0648 JavaScript\u060C \u0644\u0625\u062F\u0627\u0631\u0629 \u0623\u062C\u0647\u0632\u0629 \u0627\u0644\u0644\u0627\u0628\u062A\u0648\u0628 \u0648\u0627\u0644\u0647\u0648\u0627\u062A\u0641 \u0648\u0645\u062A\u0627\u0628\u0639\u0629 \u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A \u0648\u0627\u0644\u0645\u062E\u0632\u0648\u0646 \u0628\u062F\u0642\u0629.",fullDescription:"\u062A\u0648\u0641\u0631 \u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645 iStore \u0648\u0627\u062C\u0647\u0629 \u062A\u062D\u0644\u064A\u0644\u064A\u0629 \u062F\u0642\u064A\u0642\u0629 \u0644\u062A\u062C\u0627\u0631\u0629 \u0627\u0644\u0623\u062C\u0647\u0632\u0629 \u0627\u0644\u0625\u0644\u0643\u062A\u0631\u0648\u0646\u064A\u0629 \u0627\u0644\u0630\u0643\u064A\u0629. \u062A\u0633\u0647\u0644 \u0627\u0644\u0644\u0648\u062D\u0629 \u0625\u062F\u0627\u0631\u0629 \u0627\u0644\u0645\u062E\u0632\u0648\u0646 \u0648\u062A\u062A\u0628\u0639 \u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A \u0648\u062A\u0635\u0646\u064A\u0641 \u0627\u0644\u0645\u0646\u062A\u062C\u0627\u062A \u0636\u0645\u0646 \u0628\u064A\u0626\u0629 \u0625\u062F\u0627\u0631\u064A\u0629 \u0645\u062A\u0637\u0648\u0631\u0629 \u062A\u0631\u0643\u0632 \u0639\u0644\u0649 \u0648\u0636\u0648\u062D \u0627\u0644\u0628\u064A\u0627\u0646\u0627\u062A \u0627\u0644\u0645\u0627\u0644\u064A\u0629 \u0648\u062A\u062A\u0628\u0639 \u0627\u0644\u0625\u064A\u0631\u0627\u062F\u0627\u062A \u0627\u0644\u0634\u0647\u0631\u064A\u0629 \u0644\u0644\u0623\u062C\u0647\u0632\u0629 \u0627\u0644\u062A\u0642\u0646\u064A\u0629.",features:["\u0646\u0638\u0627\u0645 \u0645\u062A\u0643\u0627\u0645\u0644 \u0644\u062A\u062A\u0628\u0639 \u0627\u0644\u0645\u062E\u0632\u0648\u0646 \u0648\u0627\u0644\u0645\u0628\u064A\u0639\u0627\u062A \u0641\u064A \u0648\u0627\u062C\u0647\u0629 \u0639\u0635\u0631\u064A\u0629 \u0648\u0633\u0644\u0633\u0629.","\u0645\u062E\u0637\u0637\u0627\u062A \u062A\u062D\u0644\u064A\u0644\u064A\u0629 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0644\u0645\u062A\u0627\u0628\u0639\u0629 \u0627\u062A\u062C\u0627\u0647\u0627\u062A \u0627\u0644\u0625\u064A\u0631\u0627\u062F\u0627\u062A \u0648\u0627\u0644\u0643\u0645\u064A\u0627\u062A \u0627\u0644\u0645\u062A\u0648\u0641\u0631\u0629.","\u062A\u0635\u0645\u064A\u0645 \u0644\u0648\u062D\u0629 \u0625\u062F\u0627\u0631\u0629 \u062A\u062C\u0632\u0626\u0629 \u0623\u0646\u064A\u0642 \u0628\u0627\u0644\u0648\u0636\u0639 \u0627\u0644\u0644\u064A\u0644\u064A.","\u062C\u062F\u0627\u0648\u0644 \u0648\u0634\u0628\u0643\u0627\u062A \u0628\u064A\u0627\u0646\u0627\u062A \u0645\u062A\u062C\u0627\u0648\u0628\u0629 \u0644\u062A\u0633\u0647\u064A\u0644 \u0642\u0631\u0627\u0621\u0629 \u0627\u0644\u0623\u0631\u0642\u0627\u0645 \u0627\u0644\u0645\u0627\u0644\u064A\u0629.","\u0642\u0648\u0627\u0626\u0645 \u0625\u062C\u0631\u0627\u0621\u0627\u062A \u0633\u0631\u064A\u0639\u0629 \u0644\u0625\u0636\u0627\u0641\u0629 \u0648\u062A\u0639\u062F\u064A\u0644 \u0627\u0644\u0645\u0646\u062A\u062C\u0627\u062A \u0627\u0644\u0625\u0644\u0643\u062A\u0631\u0648\u0646\u064A\u0629 \u0628\u0633\u0647\u0648\u0644\u0629."],tags:["\u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645","\u0625\u062F\u0627\u0631\u0629 \u062A\u062C\u0627\u0631\u0629 \u0625\u0644\u0643\u062A\u0631\u0648\u0646\u064A\u0629","\u062A\u062D\u0644\u064A\u0644\u0627\u062A"]},de:{category:"Dashboard",desc:"Ein Dashboard f\xFCr einen Elektronikfachhandel mit HTML, CSS und JavaScript zur effizienten Nachverfolgung von Produkten, Verk\xE4ufen und Lagerbest\xE4nden.",fullDescription:"Das iStore Admin Dashboard bietet eine analysegest\xFCtzte Verwaltung f\xFCr den Elektronikeinzelhandel. Es optimiert Bestandsf\xFChrung, Verkaufstracking und Warengruppierung durch \xFCbersichtliche Diagramme zu Umsatz und Lagerbewegungen.",features:["Integrierte Inventar- und Verkaufsverfolgung in einer klaren Oberfl\xE4che.","Interaktive Analysediagramme f\xFCr Umsatztrends und Lagerbest\xE4nde.","Modernes Retail-Admin-Interface mit fokusiertem Dark-Mode-Design.","Responsive Tabellen und Raster zur \xFCbersichtlichen Datenvisualisierung.","Schnellaktionen zum einfachen Hinzuf\xFCgen und Bearbeiten von Artikeln."],tags:["Dashboard","E-Commerce Admin","Analytik"]}}},{title:"Prime Estate Admin Dashboard",desc:"A modern real estate company website built with HTML, CSS, and JavaScript, featuring sleek design, smooth animations, and a responsive layout to showcase properties, highlight listings, and provide an engaging experience for buyers and investors.",image:"data/card8.png",fullDescription:"Prime Estate serves as a robust real estate administration and listing dashboard. The design ensures high visibility for premium property listings while offering powerful management tools for brokers and agents. It includes features for tracking client leads, monitoring property views, and managing agent portfolios, all wrapped in a sophisticated, minimalist interface.",features:["Property Listing Management UI with status toggles.","Sleek and Modern Aesthetic suitable for high-end real estate.","Interactive Data Visualizations for property market trends.","Responsive Admin Layout for agents on-the-go.","Integrated lead tracking and client relationship mockups."],tags:["Real Estate","Dashboard","Admin Panel"],category:"Dashboard",live:"https://nancyahmedzzz.github.io/Prime-Estate-Admin-Dashboard/",i18n:{ar:{category:"\u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645",desc:"\u0645\u0646\u0635\u0629 \u0639\u0642\u0627\u0631\u064A\u0629 \u0645\u062A\u0642\u062F\u0645\u0629 \u0628\u0640 HTML \u0648 CSS \u0648 JavaScript\u060C \u062A\u0648\u0641\u0631 \u0623\u062F\u0648\u0627\u062A \u0627\u062D\u062A\u0631\u0627\u0641\u064A\u0629 \u0644\u0644\u0648\u0633\u0637\u0627\u0621 \u0644\u0639\u0631\u0636 \u0627\u0644\u0639\u0642\u0627\u0631\u0627\u062A \u0648\u0645\u062A\u0627\u0628\u0639\u0629 \u0627\u0647\u062A\u0645\u0627\u0645\u0627\u062A \u0627\u0644\u0645\u0633\u062A\u062B\u0645\u0631\u064A\u0646 \u0648\u0627\u0644\u0639\u0645\u0644\u0627\u0621.",fullDescription:"\u062A\u0645\u062B\u0644 \u0645\u0646\u0635\u0629 Prime Estate \u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645 \u0648\u0625\u062F\u0627\u0631\u0629 \u0639\u0642\u0627\u0631\u064A\u0629 \u0642\u0648\u064A\u0629 \u0648\u0645\u0628\u062A\u0643\u0631\u0629. \u062A\u0645\u0646\u062D \u0627\u0644\u0645\u0646\u0635\u0629 \u0627\u0644\u0639\u0642\u0627\u0631\u0627\u062A \u0627\u0644\u0645\u0645\u064A\u0632\u0629 \u0623\u0642\u0635\u0649 \u062F\u0631\u062C\u0627\u062A \u0627\u0644\u0638\u0647\u0648\u0631 \u0627\u0644\u062C\u0630\u0627\u0628\u060C \u0645\u0639 \u062A\u0632\u0648\u064A\u062F \u0627\u0644\u0648\u0643\u0644\u0627\u0621 \u0627\u0644\u0639\u0642\u0627\u0631\u064A\u064A\u0646 \u0628\u0623\u062F\u0648\u0627\u062A \u0630\u0643\u064A\u0629 \u0644\u0645\u062A\u0627\u0628\u0639\u0629 \u0637\u0644\u0628\u0627\u062A \u0627\u0644\u0639\u0645\u0644\u0627\u0621 \u0648\u062A\u062D\u0644\u064A\u0644 \u0645\u0624\u0634\u0631\u0627\u062A \u0627\u0644\u0623\u0633\u0639\u0627\u0631 \u0648\u0627\u0644\u0627\u0647\u062A\u0645\u0627\u0645 \u0628\u0627\u0644\u0639\u0642\u0627\u0631\u0627\u062A \u0627\u0644\u0645\u0639\u0631\u0648\u0636\u0629.",features:["\u0648\u0627\u062C\u0647\u0629 \u0645\u062A\u0637\u0648\u0631\u0629 \u0644\u0625\u062F\u0627\u0631\u0629 \u0642\u0648\u0627\u0626\u0645 \u0627\u0644\u0639\u0642\u0627\u0631\u0627\u062A \u0645\u0639 \u0625\u0645\u0643\u0627\u0646\u064A\u0629 \u062A\u062D\u062F\u064A\u062B \u0627\u0644\u062D\u0627\u0644\u0629 \u0641\u0648\u0631\u0627\u064B.","\u0645\u0638\u0647\u0631 \u062C\u0645\u0627\u0644\u064A \u0631\u0627\u0642\u064D \u064A\u062A\u0646\u0627\u0633\u0628 \u0645\u0639 \u0645\u0639\u0627\u064A\u064A\u0631 \u0627\u0644\u062A\u0633\u0648\u064A\u0642 \u0627\u0644\u0639\u0642\u0627\u0631\u064A \u0627\u0644\u0641\u0627\u062E\u0631.","\u0631\u0633\u0648\u0645 \u0628\u064A\u0627\u0646\u064A\u0629 \u062A\u0641\u0627\u0639\u0644\u064A\u0629 \u0644\u062A\u062D\u0644\u064A\u0644 \u0627\u062A\u062C\u0627\u0647\u0627\u062A \u0623\u0633\u0639\u0627\u0631 \u0648\u0633\u0648\u0642 \u0627\u0644\u0639\u0642\u0627\u0631\u0627\u062A.","\u062A\u0635\u0645\u064A\u0645 \u0625\u062F\u0627\u0631\u064A \u0645\u062A\u062C\u0627\u0648\u0628 \u064A\u0645\u0643\u0646 \u0627\u0644\u0648\u0643\u0644\u0627\u0621 \u0627\u0644\u0639\u0642\u0627\u0631\u064A\u064A\u0646 \u0645\u0646 \u0627\u0644\u0639\u0645\u0644 \u0623\u062B\u0646\u0627\u0621 \u0627\u0644\u062A\u0646\u0642\u0644.","\u0623\u062F\u0648\u0627\u062A \u0645\u062F\u0645\u062C\u0629 \u0644\u0645\u062A\u0627\u0628\u0639\u0629 \u0627\u0644\u0639\u0645\u0644\u0627\u0621 \u0627\u0644\u0645\u062D\u062A\u0645\u0644\u064A\u0646 \u0648\u062A\u0648\u062B\u064A\u0642 \u0637\u0644\u0628\u0627\u062A \u0627\u0644\u0634\u0631\u0627\u0621."],tags:["\u0639\u0642\u0627\u0631\u0627\u062A","\u0644\u0648\u062D\u0629 \u062A\u062D\u0643\u0645","\u0644\u0648\u062D\u0629 \u0625\u062F\u0627\u0631\u0629"]},de:{category:"Dashboard",desc:"Ein Administrations-Dashboard f\xFCr ein Immobilienunternehmen mit HTML, CSS und JavaScript zur Pr\xE4sentation von Objekten und Betreuung von Interessenten.",fullDescription:"Prime Estate vereint ein repr\xE4sentatives Objekt-Listing mit Werkzeugen f\xFCr Immobilienmakler. Die Plattform erm\xF6glicht die Verwaltung von Expos\xE9s, das Monitoring von Objektanfragen und die Analyse aktueller Marktbewegungen in einem minimalistischen Design.",features:["Verwaltung von Immobilienangeboten mit Status-Umschaltung.","Hochwertiges, modernes Design, passend f\xFCr Premium-Immobilien.","Interaktive Visualisierungen f\xFCr Markttrends und Objektstatistiken.","Responsives Layout f\xFCr Makler auf Tablets und Smartphones.","Integrierte Erfassung von Interessenten und Kontaktanfragen."],tags:["Immobilien","Dashboard","Admin-Panel"]}}},{title:"Buying Your Own Car",desc:"(Team Project) \u2013 HTML, CSS, JavaScript.",image:"data/card9.png",fullDescription:"This collaborative team project represents a joint effort to build a comprehensive car purchasing portal using foundational web technologies. It focuses heavily on clean coding practices, version control coordination via Git, and responsive design implementation. The platform allows users to browse models, compare features, and initiate purchase workflows in a structured environment.",features:["Collaborative Team Development environment using Git/GitHub.","HTML, CSS, and JavaScript Integration across multiple developers.","Responsive Web Design ensuring functionality on mobile devices.","Clean and Maintainable Code Structure adhering to team standards.","Dynamic form validation for the purchase inquiry pipeline."],tags:["Team Project","Web","Git Collaboration"],category:"Site",github:"https://github.com/MostafaAlshennawy1/Web_Project",i18n:{ar:{category:"\u0645\u0648\u0642\u0639 \u0648\u064A\u0628",desc:"(\u0645\u0634\u0631\u0648\u0639 \u062C\u0645\u0627\u0639\u064A) \u2013 \u0645\u0637\u0648\u0631 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 HTML \u0648 CSS \u0648 JavaScript.",fullDescription:"\u0645\u0634\u0631\u0648\u0639 \u062C\u0645\u0627\u0639\u064A \u062A\u0645 \u062A\u0646\u0641\u064A\u0630\u0647 \u0628\u0627\u0644\u062A\u0639\u0627\u0648\u0646 \u0644\u0628\u0646\u0627\u0621 \u0628\u0648\u0627\u0628\u0629 \u0645\u062A\u0643\u0627\u0645\u0644\u0629 \u0644\u0634\u0631\u0627\u0621 \u0627\u0644\u0633\u064A\u0627\u0631\u0627\u062A \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 \u062A\u0642\u0646\u064A\u0627\u062A \u0627\u0644\u0648\u064A\u0628 \u0627\u0644\u0623\u0633\u0627\u0633\u064A\u0629. \u0631\u0643\u0632 \u0627\u0644\u0645\u0634\u0631\u0648\u0639 \u0639\u0644\u0649 \u0627\u0644\u0627\u0644\u062A\u0632\u0627\u0645 \u0628\u0623\u0641\u0636\u0644 \u0645\u0645\u0627\u0631\u0633\u0627\u062A \u0627\u0644\u0628\u0631\u0645\u062C\u0629 \u0627\u0644\u0646\u0638\u064A\u0641\u0629\u060C \u0648\u0627\u0644\u062A\u0646\u0633\u064A\u0642 \u0639\u0628\u0631 Git\u060C \u0648\u0628\u0646\u0627\u0621 \u062A\u062C\u0631\u0628\u0629 \u0645\u0633\u062A\u062E\u062F\u0645 \u0645\u062A\u062C\u0627\u0648\u0628\u0629 \u062A\u0633\u0645\u062D \u0628\u0645\u0642\u0627\u0631\u0646\u0629 \u0627\u0644\u0645\u0648\u062F\u064A\u0644\u0627\u062A \u0648\u0625\u0631\u0633\u0627\u0644 \u0637\u0644\u0628\u0627\u062A \u0627\u0644\u0634\u0631\u0627\u0621 \u0628\u0633\u0647\u0648\u0644\u0629.",features:["\u0628\u064A\u0626\u0629 \u062A\u0637\u0648\u064A\u0631 \u062A\u0639\u0627\u0648\u0646\u064A\u0629 \u0645\u0634\u062A\u0631\u0643\u0629 \u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u0639\u0645\u0644 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 Git \u0648 GitHub.","\u062A\u0643\u0627\u0645\u0644 \u0645\u062A\u0642\u0646 \u0628\u064A\u0646 \u062A\u0642\u0646\u064A\u0627\u062A HTML \u0648 CSS \u0648 JavaScript \u0628\u064A\u0646 \u0623\u0639\u0636\u0627\u0621 \u0627\u0644\u0641\u0631\u064A\u0642.","\u062A\u0635\u0645\u064A\u0645 \u0648\u064A\u0628 \u0645\u062A\u062C\u0627\u0648\u0628 \u064A\u0636\u0645\u0646 \u0639\u0645\u0644 \u0627\u0644\u0645\u0646\u0635\u0629 \u0628\u0643\u0641\u0627\u0621\u0629 \u0639\u0644\u0649 \u0645\u062E\u062A\u0644\u0641 \u0627\u0644\u0623\u062C\u0647\u0632\u0629.","\u0628\u0646\u064A\u0629 \u0643\u0648\u062F \u0646\u0638\u064A\u0641\u0629 \u0648\u0642\u0627\u0628\u0644\u0629 \u0644\u0644\u0635\u064A\u0627\u0646\u0629 \u062A\u062A\u0648\u0627\u0641\u0642 \u0645\u0639 \u0645\u0639\u0627\u064A\u064A\u0631 \u0627\u0644\u0641\u0631\u064A\u0642 \u0627\u0644\u0628\u0631\u0645\u062C\u064A\u0629.","\u062A\u062D\u0642\u0642 \u062F\u064A\u0646\u0627\u0645\u064A\u0643\u064A \u0645\u0646 \u0635\u062D\u0629 \u0627\u0644\u0645\u062F\u062E\u0644\u0627\u062A \u0641\u064A \u0646\u0645\u0648\u0630\u062C \u0627\u0633\u062A\u0641\u0633\u0627\u0631\u0627\u062A \u0627\u0644\u0634\u0631\u0627\u0621."],tags:["\u0645\u0634\u0631\u0648\u0639 \u062C\u0645\u0627\u0639\u064A","\u0648\u064A\u0628","\u062A\u0639\u0627\u0648\u0646 \u0639\u0628\u0631 Git"]},de:{category:"Webseite",desc:"(Teamprojekt) \u2013 Entwickelt mit HTML, CSS und JavaScript.",fullDescription:"Dieses kollaborative Teamprojekt ist ein Portal f\xFCr den Autokauf auf Basis grundlegender Webtechnologien. Der Schwerpunkt lag auf sauberer Code-Struktur, Versionsverwaltung \xFCber Git und der Umsetzung eines responsiven Interfaces f\xFCr Fahrzeugvergleiche und Kaufanfragen.",features:["Kollaborative Teamentwicklung mit Git und GitHub.","Nahtloses Zusammenspiel von HTML, CSS und JavaScript.","Responsives Webdesign f\xFCr zuverl\xE4ssige Funktion auf Mobilger\xE4ten.","Saubere, wartbare Code-Struktur nach Team-Standards.","Dynamische Formularvalidierung im Kaufanfrage-Prozess."],tags:["Teamprojekt","Web","Git-Kollaboration"]}}},{title:"IPC Chat System \u2013 C++",desc:"(Team Project) Implemented a chat system using sockets and shared memory, and multithreading and synchronization techniques",image:"https://images.unsplash.com/photo-1526374965328-7f61d4dc18c5?auto=format&fit=crop&q=80&w=800",fullDescription:"A robust Inter-Process Communication (IPC) chat system developed entirely in C++. This low-level systems project demonstrates advanced operating system concepts including network sockets, shared memory allocation, multithreading, and complex synchronization to enable seamless, real-time communication between multiple clients without data races or deadlocks.",features:["C++ Socket Programming for reliable network data transmission.","Shared Memory Implementation for high-speed local data access.","Multithreading and Synchronization using mutexes and semaphores.","Real-Time Chat Functionality supporting multiple concurrent users.","Robust error handling and memory leak prevention."],tags:["C++","Networking","Multithreading","IPC"],category:"chat system",github:"https://nancyahmedzzz.github.io/IPC-Chat-System-/",i18n:{ar:{category:"\u0646\u0638\u0627\u0645 \u0645\u062D\u0627\u062F\u062B\u0629",desc:"(\u0645\u0634\u0631\u0648\u0639 \u062C\u0645\u0627\u0639\u064A) \u0646\u0638\u0627\u0645 \u0645\u062D\u0627\u062F\u062B\u0629 \u0645\u0637\u0648\u0631 \u0628\u0644\u063A\u0629 C++ \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 \u0627\u0644\u0645\u0642\u0627\u0628\u0633 \u0648\u0627\u0644\u0630\u0627\u0643\u0631\u0629 \u0627\u0644\u0645\u0634\u062A\u0631\u0643\u0629 \u0648\u062A\u0639\u062F\u062F \u0627\u0644\u0645\u0633\u0627\u0631\u0627\u062A \u0648\u062A\u0642\u0646\u064A\u0627\u062A \u0627\u0644\u062A\u0632\u0627\u0645\u0646.",fullDescription:"\u0646\u0638\u0627\u0645 \u0645\u062D\u0627\u062F\u062B\u0629 \u0648\u0627\u062A\u0635\u0627\u0644 \u0628\u064A\u0646 \u0627\u0644\u0639\u0645\u0644\u064A\u0627\u062A (IPC) \u062A\u0645 \u062A\u0637\u0648\u064A\u0631\u0647 \u0628\u0644\u063A\u0629 C++. \u064A\u0648\u0636\u062D \u0627\u0644\u0645\u0634\u0631\u0648\u0639 \u0645\u0641\u0627\u0647\u064A\u0645 \u0645\u062A\u0642\u062F\u0645\u0629 \u0641\u064A \u0623\u0646\u0638\u0645\u0629 \u0627\u0644\u062A\u0634\u063A\u064A\u0644 \u062A\u0634\u0645\u0644 \u0645\u0642\u0627\u0628\u0633 \u0627\u0644\u0634\u0628\u0643\u0629 \u0648\u0627\u0644\u0630\u0627\u0643\u0631\u0629 \u0627\u0644\u0645\u0634\u062A\u0631\u0643\u0629 \u0648\u062A\u0639\u062F\u062F \u062E\u064A\u0648\u0637 \u0627\u0644\u062A\u0646\u0641\u064A\u0630 \u0648\u0627\u0644\u062A\u0632\u0627\u0645\u0646 \u0644\u0645\u0646\u0639 \u062A\u0635\u0627\u062F\u0645 \u0627\u0644\u0628\u064A\u0627\u0646\u0627\u062A \u0648\u0636\u0645\u0627\u0646 \u0645\u062D\u0627\u062F\u062B\u0629 \u0644\u062D\u0638\u064A\u0629 \u0645\u0633\u062A\u0642\u0631\u0629 \u0628\u064A\u0646 \u0639\u062F\u0629 \u0623\u062C\u0647\u0632\u0629.",features:["\u0628\u0631\u0645\u062C\u0629 \u0645\u0642\u0627\u0628\u0633 C++ \u0644\u0646\u0642\u0644 \u0627\u0644\u0628\u064A\u0627\u0646\u0627\u062A \u0639\u0628\u0631 \u0627\u0644\u0634\u0628\u0643\u0629 \u0628\u0645\u0648\u062B\u0648\u0642\u064A\u0629 \u0639\u0627\u0644\u064A\u0629.","\u0627\u0633\u062A\u062E\u062F\u0627\u0645 \u0627\u0644\u0630\u0627\u0643\u0631\u0629 \u0627\u0644\u0645\u0634\u062A\u0631\u0643\u0629 \u0644\u0644\u0648\u0635\u0648\u0644 \u0627\u0644\u0633\u0631\u064A\u0639 \u0625\u0644\u0649 \u0627\u0644\u0628\u064A\u0627\u0646\u0627\u062A \u0645\u062D\u0644\u064A\u0627\u064B.","\u0625\u062F\u0627\u0631\u0629 \u0627\u0644\u0645\u0633\u0627\u0631\u0627\u062A \u0627\u0644\u0645\u062A\u0639\u062F\u062F\u0629 \u0648\u0627\u0644\u062A\u0632\u0627\u0645\u0646 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 Mutexes \u0648 Semaphores.","\u0645\u062D\u0627\u062F\u062B\u0629 \u0641\u0648\u0631\u064A\u0629 \u0622\u0646\u064A\u0629 \u062A\u062F\u0639\u0645 \u0639\u062F\u0629 \u0645\u0633\u062A\u062E\u062F\u0645\u064A\u0646 \u0645\u062A\u0635\u0644\u064A\u0646 \u0641\u064A \u0646\u0641\u0633 \u0627\u0644\u0648\u0642\u062A.","\u0645\u0639\u0627\u0644\u062C\u0629 \u062F\u0642\u064A\u0642\u0629 \u0644\u0644\u0623\u062E\u0637\u0627\u0621 \u0648\u0627\u0644\u0648\u0642\u0627\u064A\u0629 \u0645\u0646 \u062A\u0633\u0631\u064A\u0628\u0627\u062A \u0627\u0644\u0630\u0627\u0643\u0631\u0629 \u0648\u0627\u0644\u062C\u0645\u0648\u062F."],tags:["C++","\u0634\u0628\u0643\u0627\u062A","\u062A\u0639\u062F\u062F \u0627\u0644\u0645\u0633\u0627\u0631\u0627\u062A","IPC"]},de:{category:"Chat-System",desc:"(Teamprojekt) Chat-System in C++ unter Verwendung von Sockets, Shared Memory, Multithreading und Synchronisationstechniken.",fullDescription:"Ein systemnahes Inter-Process-Communication (IPC) Chat-System in C++. Das Projekt demonstriert fortgeschrittene Betriebssystemkonzepte wie Netzwerk-Sockets, Shared Memory und Thread-Synchronisation f\xFCr stabile Echtzeitkommunikation ohne Race Conditions.",features:["C++-Socket-Programmierung f\xFCr zuverl\xE4ssigen Netzwerkdatentransfer.","Shared-Memory-Implementierung f\xFCr schnellen lokalen Datenzugriff.","Multithreading und Synchronisation mittels Mutexen und Semaphoren.","Echtzeit-Chat-Funktionalit\xE4t f\xFCr mehrere gleichzeitige Clients.","Robuste Fehlerbehandlung und Vermeidung von Speicherlecks."],tags:["C++","Netzwerk","Multithreading","IPC"]}}},{title:"Maze Solver",desc:"Built a maze-solving with Applying algorithmic thinking to find optimal paths efficiently.",image:"data/card11.png",fullDescription:"The Maze Solver project applies core computer science algorithmic concepts to find optimal paths through complex, dynamically generated structures. Built in Python, it showcases strong problem-solving skills and an deep understanding of algorithmic efficiency, utilizing pathfinding algorithms like BFS, DFS, or A* to navigate from start to finish.",features:["Python Algorithmic Implementation of complex logic.","Optimal Pathfinding Logic using standard search algorithms.","Efficient Data Structures for grid and node representation.","Algorithmic Thinking Demonstration for solving spatial problems.","Visual output representation of the solved path."],tags:["Python","Algorithms","Problem Solving"],category:"Maze Solver",github:"https://nancyahmedzzz.github.io/Maze-Solver-/",i18n:{ar:{category:"\u062D\u0644 \u0627\u0644\u0645\u062A\u0627\u0647\u0627\u062A",desc:"\u0628\u0631\u0646\u0627\u0645\u062C \u0644\u062D\u0644 \u0627\u0644\u0645\u062A\u0627\u0647\u0627\u062A \u0648\u062A\u0637\u0628\u064A\u0642 \u0627\u0644\u062A\u0641\u0643\u064A\u0631 \u0627\u0644\u062E\u0648\u0627\u0631\u0632\u0645\u064A \u0644\u0644\u0639\u062B\u0648\u0631 \u0639\u0644\u0649 \u0627\u0644\u0645\u0633\u0627\u0631 \u0627\u0644\u0623\u0645\u062B\u0644 \u0628\u0623\u0639\u0644\u0649 \u0643\u0641\u0627\u0621\u0629.",fullDescription:"\u0645\u0634\u0631\u0648\u0639 \u062D\u0644 \u0627\u0644\u0645\u062A\u0627\u0647\u0627\u062A \u064A\u0637\u0628\u0642 \u0645\u0628\u0627\u062F\u0626 \u0639\u0644\u0648\u0645 \u0627\u0644\u062D\u0627\u0633\u0628 \u0648\u0627\u0644\u062E\u0648\u0627\u0631\u0632\u0645\u064A\u0627\u062A \u0644\u0644\u0639\u062B\u0648\u0631 \u0639\u0644\u0649 \u0627\u0644\u0645\u0633\u0627\u0631 \u0627\u0644\u0623\u0642\u0635\u0631 \u0648\u0627\u0644\u0623\u0645\u062B\u0644 \u0639\u0628\u0631 \u0645\u062A\u0627\u0647\u0627\u062A \u0645\u0639\u0642\u062F\u0629. \u0637\u064F\u0648\u0651\u0631 \u0627\u0644\u0645\u0634\u0631\u0648\u0639 \u0628\u0644\u063A\u0629 Python \u0648\u064A\u0639\u062A\u0645\u062F \u0639\u0644\u0649 \u062E\u0648\u0627\u0631\u0632\u0645\u064A\u0627\u062A \u0645\u062B\u0644 BFS \u0648 DFS \u0648 A* \u0645\u0639 \u0645\u0639\u0627\u0644\u062C\u0629 \u0628\u0635\u0631\u064A\u0629 \u0648\u0627\u0636\u062D\u0629 \u0644\u0644\u062D\u0644 \u0627\u0644\u0646\u0647\u0627\u0626\u064A.",features:["\u062A\u0637\u0628\u064A\u0642 \u062E\u0648\u0627\u0631\u0632\u0645\u064A \u0628\u0644\u063A\u0629 Python \u0644\u0644\u062A\u0639\u0627\u0645\u0644 \u0645\u0639 \u0627\u0644\u0645\u0646\u0637\u0642 \u0627\u0644\u0628\u0631\u0645\u062C\u064A \u0627\u0644\u0645\u0639\u0642\u062F.","\u062A\u062D\u062F\u064A\u062F \u0627\u0644\u0645\u0633\u0627\u0631\u0627\u062A \u0627\u0644\u0645\u062B\u0644\u0649 \u0628\u0627\u0633\u062A\u062E\u062F\u0627\u0645 \u062E\u0648\u0627\u0631\u0632\u0645\u064A\u0627\u062A \u0627\u0644\u0628\u062D\u062B \u0627\u0644\u0642\u064A\u0627\u0633\u064A\u0629 (BFS \u0648 DFS \u0648 A*).","\u0647\u064A\u0627\u0643\u0644 \u0628\u064A\u0627\u0646\u0627\u062A \u0641\u0639\u0627\u0644\u0629 \u0644\u062A\u0645\u062B\u064A\u0644 \u0627\u0644\u0634\u0628\u0643\u0627\u062A \u0648\u0627\u0644\u0639\u0642\u062F \u0627\u0644\u0628\u0631\u0645\u062C\u064A\u0629 \u0628\u062F\u0642\u0629.","\u062A\u0637\u0628\u064A\u0642 \u0639\u0645\u0644\u064A \u0644\u0644\u062A\u0641\u0643\u064A\u0631 \u0627\u0644\u062E\u0648\u0627\u0631\u0632\u0645\u064A \u0641\u064A \u062D\u0644 \u0627\u0644\u0645\u0634\u0643\u0644\u0627\u062A \u0627\u0644\u0645\u0643\u0627\u0646\u064A\u0629 \u0648\u0627\u0644\u0647\u0646\u062F\u0633\u064A\u0629.","\u0639\u0631\u0636 \u0628\u0635\u0631\u064A \u062A\u0648\u0636\u064A\u062D\u064A \u0644\u0644\u0645\u0633\u0627\u0631 \u0627\u0644\u0630\u064A \u062A\u0645 \u0627\u0644\u0648\u0635\u0648\u0644 \u0625\u0644\u064A\u0647 \u0644\u062D\u0644 \u0627\u0644\u0645\u062A\u0627\u0647\u0629."],tags:["Python","\u062E\u0648\u0627\u0631\u0632\u0645\u064A\u0627\u062A","\u062D\u0644 \u0627\u0644\u0645\u0634\u0643\u0644\u0627\u062A"]},de:{category:"Labyrinth-L\xF6ser",desc:"Labyrinth-L\xF6ser mit algorithmischem Denken zur effizienten Ermittlung optimaler Pfade.",fullDescription:"Das Projekt Maze Solver nutzt Kernkonzepte der Informatik zur Bestimmung k\xFCrzester Pfade in komplexen Labyrinthen. Umgesetzt in Python, demonstriert es Pfadfindungsalgorithmen wie BFS, DFS und A* mit klarer Visualisierung des L\xF6sungswegs.",features:["Algorithmische Python-Implementierung komplexer Logik.","Optimale Pfadfindung mit Standardsuchalgorithmen wie BFS, DFS oder A*.","Effiziente Datenstrukturen zur Repr\xE4sentation von Rastern und Knoten.","Demonstration algorithmischen Denkens zur L\xF6sung r\xE4umlicher Aufgaben.","Visuelle Darstellung des berechneten L\xF6sungswegs."],tags:["Python","Algorithmen","Probleml\xF6sung"]}}}]};var cs=class n{document=ce(ht);currentProject=It(null);project=this.currentProject.asReadonly();open(e){this.currentProject.set(e),this.document.body.style.overflow="hidden"}close(){this.currentProject()&&(this.currentProject.set(null),this.document.body.style.overflow="")}static \u0275fac=function(t){return new(t||n)};static \u0275prov=gt({token:n,factory:n.\u0275fac,providedIn:"root"})};var eR=["showcase"],lx=(n,e)=>e.title;function tR(n,e){if(n&1){let t=Do();d(0,`
          `),b(1,"article",25),qt("click",function(){let r=wr(t).$index,o=Ti();return Tr(o.onCardClick(r))}),d(2,`
            `),b(3,"div",26),d(4,`
              `),b(5,"div",27),d(6,`
                `),Q(7,"div",28),d(8,`
                `),Q(9,"img",29),d(10,`
                `),b(11,"div",30),d(12,`
                  `),b(13,"div",31),d(14,`
                    `),b(15,"span",32),d(16),w(),d(17,`
                    `),b(18,"span",33),d(19,`
                      `),b(20,"span"),d(21),w(),d(22,`
                      `),Q(23,"i",34),d(24,`
                    `),w(),d(25,`
                  `),w(),d(26,`
                `),w(),d(27,`
              `),w(),d(28,`
            `),w(),d(29,`
          `),w(),d(30,`
          `)}if(n&2){let t=e.$implicit,i=e.$index,r=Ti();Z(),Qf(r.cardClass(i)),oe("title",t.title),bi("data-index",i),Z(8),oe("src",t.image)("alt",t.title),Z(7),Wt(t.title),Z(5),Wt(r.detailsLabel())}}function nR(n,e){if(n&1){let t=Do();d(0,`
        `),b(1,"button",35),qt("click",function(){let r=wr(t).$index,o=Ti();return Tr(o.goTo(r))}),w(),d(2,`
        `)}if(n&2){let t=e.$index,i=Ti();Z(),Pt("is-active",t===i.index()),bi("data-dot-index",t)("aria-label","Go to project "+(t+1))}}var iR=45,rR=60,au=class n{language=ce(cn);projectModal=ce(cs);showcase=y_("showcase");projects=su.projects;total=this.projects.length;totalLabel=String(this.total).padStart(2,"0");index=It(0);currentLabel=Ft(()=>String(this.index()+1).padStart(2,"0"));detailsLabel=Ft(()=>this.language.translate("proj_card_details")??"Details");touchStartX=0;dragStartX=0;isDragging=!1;ngAfterViewInit(){window.addEventListener("keydown",this.onKeydown);let e=this.showcase()?.nativeElement;e?.addEventListener("touchstart",this.onTouchStart,{passive:!0}),e?.addEventListener("touchend",this.onTouchEnd,{passive:!0}),e?.addEventListener("mousedown",this.onMouseDown),window.addEventListener("mouseup",this.onMouseUp)}ngOnDestroy(){window.removeEventListener("keydown",this.onKeydown),window.removeEventListener("mouseup",this.onMouseUp);let e=this.showcase()?.nativeElement;e?.removeEventListener("touchstart",this.onTouchStart),e?.removeEventListener("touchend",this.onTouchEnd),e?.removeEventListener("mousedown",this.onMouseDown)}cardClass(e){let t=this.circularDistance(e);return`proj-card ${t===0?"is-active":t===-1?"is-prev":t===1?"is-next":t===-2?"is-far-prev":t===2?"is-far-next":"is-hidden"}`}onCardClick(e){if(e!==this.index()){this.goTo(e);return}this.openDetails(this.projects[e])}goTo(e){this.index.set((e%this.total+this.total)%this.total)}next(){this.goTo(this.index()+1)}prev(){this.goTo(this.index()-1)}openDetails(e){e&&this.projectModal.open(e)}circularDistance(e){let t=e-this.index();return t>this.total/2&&(t-=this.total),t<-this.total/2&&(t+=this.total),t}onKeydown=e=>{if(this.projectModal.project())return;let t=e.target;t&&(t.tagName==="INPUT"||t.tagName==="TEXTAREA")||(e.key==="ArrowLeft"?this.prev():e.key==="ArrowRight"&&this.next())};onTouchStart=e=>{this.touchStartX=e.changedTouches[0]?.screenX??0};onTouchEnd=e=>{let t=(e.changedTouches[0]?.screenX??0)-this.touchStartX;Math.abs(t)>iR&&(t<0?this.next():this.prev())};onMouseDown=e=>{let t=e.target;t?.closest("button")||t?.closest("a")||(this.isDragging=!0,this.dragStartX=e.clientX)};onMouseUp=e=>{if(!this.isDragging)return;this.isDragging=!1;let t=e.clientX-this.dragStartX;Math.abs(t)>rR&&(t<0?this.next():this.prev())};static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-projects-section"]],viewQuery:function(t,i){t&1&&kc(i.showcase,eR,5),t&2&&Jf()},decls:78,vars:8,consts:[["showcase",""],["id","work",1,"section","work-section"],[1,"work-head-row","reveal-left"],[1,"work-title",3,"appTranslateHtml"],[1,"italic-accent"],[1,"carousel-counter-controls"],["id","projTopPrev","aria-label","Previous project",1,"carousel-top-btn",3,"click","appTranslateAria"],[1,"fa-solid","fa-chevron-left"],[1,"carousel-counter-display"],["id","projCounterCurrent"],[1,"carousel-counter-sep"],["id","projCounterTotal"],["id","projTopNext","aria-label","Next project",1,"carousel-top-btn",3,"click","appTranslateAria"],[1,"fa-solid","fa-chevron-right"],["id","projectsShowcase",1,"projects-showcase"],["id","projSidePrev","aria-label","Previous project",1,"proj-nav-arrow","proj-nav-prev",3,"click","appTranslateAria"],["id","projStage",1,"proj-stage"],["id","projSideNext","aria-label","Next project",1,"proj-nav-arrow","proj-nav-next",3,"click","appTranslateAria"],["id","projDots",1,"proj-dots"],["href","https://github.com/nancyahmedzzz","target","_blank",1,"work-banner","reveal",2,"margin-top","48px"],[1,"work-banner-text"],[1,"work-banner-label"],[1,"work-banner-big",3,"appTranslateHtml"],[1,"work-banner-arrow"],[1,"fa-solid","fa-arrow-right"],[3,"click","title"],[1,"proj-card-inner"],[1,"proj-card-media"],[1,"proj-media-glow"],["loading","lazy",1,"proj-media-img",3,"src","alt"],[1,"proj-media-overlay"],[1,"proj-media-tag-hint"],[1,"proj-media-title-text"],[1,"proj-media-action-pill"],[1,"fa-solid","fa-arrow-up-right-from-square"],["type","button",1,"proj-dot",3,"click"]],template:function(t,i){t&1&&(d(0,"    "),b(1,"section",1),d(2,`
      `),b(3,"div",2),d(4,`
        `),b(5,"div"),d(6,`
          `),b(7,"h2",3),d(8,"Selected "),b(9,"span",4),d(10,"projects"),w()(),d(11,`
        `),w(),d(12,`
        `),b(13,"div",5),d(14,`
          `),b(15,"button",6),qt("click",function(){return i.prev()}),Q(16,"i",7),w(),d(17,`
          `),b(18,"div",8),d(19,`
            `),b(20,"span",9),d(21),w(),d(22," "),b(23,"span",10),d(24,"/"),w(),d(25," "),b(26,"span",11),d(27),w(),d(28,`
          `),w(),d(29,`
          `),b(30,"button",12),qt("click",function(){return i.next()}),Q(31,"i",13),w(),d(32,`
        `),w(),d(33,`
      `),w(),d(34,`

      `),d(35,`
      `),b(36,"div",14,0),d(38,`
        `),b(39,"button",15),qt("click",function(){return i.prev()}),d(40,`
          `),Q(41,"i",7),d(42,`
        `),w(),d(43,`

        `),b(44,"div",16),d(45,`
          `),Mi(46,tR,31,8,null,null,lx),w(),d(48,`

        `),b(49,"button",17),qt("click",function(){return i.next()}),d(50,`
          `),Q(51,"i",13),d(52,`
        `),w(),d(53,`
      `),w(),d(54,`

      `),d(55,`
      `),b(56,"div",18),d(57,`
        `),Mi(58,nR,3,4,null,null,lx),w(),d(60,`

      `),b(61,"a",19),d(62,`
        `),b(63,"div",20),d(64,`
          `),b(65,"div",21),d(66,"GITHUB"),w(),d(67,`
          `),b(68,"div",22),d(69,"Explore more builds on "),b(70,"strong"),d(71,"GitHub"),w()(),d(72,`
        `),w(),d(73,`
        `),b(74,"div",23),Q(75,"i",24),w(),d(76,`
      `),w(),d(77,`
    `),w()),t&2&&(Z(7),oe("appTranslateHtml","work_title"),Z(8),oe("appTranslateAria","proj_prev_aria"),Z(6),Wt(i.currentLabel()),Z(6),Wt(i.totalLabel),Z(3),oe("appTranslateAria","proj_next_aria"),Z(9),oe("appTranslateAria","proj_prev_aria"),Z(7),wi(i.projects),Z(3),oe("appTranslateAria","proj_next_aria"),Z(9),wi(i.projects),Z(10),oe("appTranslateHtml","work_banner"))},dependencies:[ai,Xt],encapsulation:2})};function oR(n,e){if(n&1&&(d(0,`
          `),b(1,"li",20),d(2,`
            `),Q(3,"i",21),d(4,`
            `),b(5,"span"),d(6),w(),d(7,`
          `),w(),d(8,`
          `)),n&2){let t=e.$implicit;Z(6),Wt(t)}}function sR(n,e){if(n&1&&(d(0,`
        `),b(1,"div",22),d(2),w(),d(3,`
        `)),n&2){let t=e.$implicit;Z(2),Wt(t)}}var cu=class n{document=ce(ht);language=ce(cn);projectModal=ce(cs);project=this.projectModal.project;translation=Ft(()=>this.project()?.i18n?.[this.language.lang()]);category=Ft(()=>{let e=this.project();return e?this.translation()?.category??e.category:""});description=Ft(()=>{let e=this.project();if(!e)return"";let t=this.translation();return t?.fullDescription??t?.desc??e.fullDescription});features=Ft(()=>{let e=this.project();return e?this.translation()?.features??e.features:[]});tags=Ft(()=>{let e=this.project();return e?this.translation()?.tags??e.tags:[]});constructor(){this.document.addEventListener("keydown",this.onKeydown)}ngOnDestroy(){this.document.removeEventListener("keydown",this.onKeydown)}close(){this.projectModal.close()}onBackdropClick(e){e.target===e.currentTarget&&this.close()}onKeydown=e=>{e.key==="Escape"&&this.project()&&this.close()};static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-project-modal"]],decls:60,vars:19,consts:[["id","modalBg",1,"modal-backdrop",3,"click"],["id","modalWindow",1,"modal"],["id","modalClose","aria-label","Close",1,"modal-close",3,"click","appTranslateAria"],[1,"fa-solid","fa-xmark"],[1,"modal-art"],["id","modalImgBg","alt","",1,"modal-art-cover-bg",3,"src"],["id","modalImg","alt","",1,"modal-art-cover",3,"src"],[1,"modal-body"],["id","modalCat",1,"modal-cat"],["id","modalTitle",1,"modal-title"],["id","modalDesc",1,"modal-desc"],["id","modalFeaturesWrap",1,"modal-features-wrap"],[1,"modal-features-title",3,"appTranslateHtml"],[1,"fa-solid","fa-circle-check"],["id","modalFeaturesList",1,"modal-features-list"],["id","modalTags",1,"modal-tags"],[1,"modal-actions"],["target","_blank","id","modalLive",1,"btn","primary","magnetic",3,"href","appTranslateHtml"],[1,"btn-arrow"],["target","_blank","id","modalGit",1,"btn","ghost","magnetic",3,"href","appTranslate"],[1,"modal-feature-item"],[1,"fa-solid","fa-circle-check","modal-feature-icon"],[1,"modal-tag"]],template:function(t,i){t&1&&(b(0,"div",0),qt("click",function(o){return i.onBackdropClick(o)}),d(1,`
  `),b(2,"div",1),d(3,`
    `),b(4,"button",2),qt("click",function(){return i.close()}),Q(5,"i",3),w(),d(6,`
    `),b(7,"div",4),d(8,`
      `),Q(9,"img",5),d(10,`
      `),Q(11,"img",6),d(12,`
    `),w(),d(13,`
    `),b(14,"div",7),d(15,`
      `),b(16,"div"),d(17,`
        `),b(18,"div",8),d(19),w(),d(20,`
        `),b(21,"h3",9),d(22),w(),d(23,`
      `),w(),d(24,`
      `),b(25,"p",10),d(26),w(),d(27,`
      `),b(28,"div",11),d(29,`
        `),b(30,"div",12),d(31,`
          `),Q(32,"i",13),d(33,` Key Highlights & Features
        `),w(),d(34,`
        `),b(35,"ul",14),d(36,`
          `),Mi(37,oR,9,1,null,null,Lc),w(),d(39,`
      `),w(),d(40,`
      `),b(41,"div",15),d(42,`
        `),Mi(43,sR,4,1,null,null,Lc),w(),d(45,`
      `),b(46,"div",16),d(47,`
        `),b(48,"a",17),d(49,"Live Demo "),b(50,"span",18),d(51,"\u2192"),w()(),d(52,`
        `),b(53,"a",19),d(54,"Source Code"),w(),d(55,`
      `),w(),d(56,`
    `),w(),d(57,`
  `),w(),d(58,`
`),w(),d(59,`
`)),t&2&&(Pt("open",!!i.project()),Z(4),oe("appTranslateAria","modal_close_aria"),Z(5),oe("src",i.project()?.image??""),Z(2),oe("src",i.project()?.image??""),Z(8),Wt(i.category()),Z(3),Wt(i.project()?.title??""),Z(4),Wt(i.description()),Z(2),No("display",i.features().length?"block":"none"),Z(2),oe("appTranslateHtml","modal_features_title"),Z(7),wi(i.features()),Z(6),wi(i.tags()),Z(5),No("display",i.project()?.live?"inline-flex":"none"),oe("href",i.project()?.live??"#",Cc)("appTranslateHtml","modal_live"),Z(5),No("display",i.project()?.github?"inline-flex":"none"),oe("href",i.project()?.github??"#",Cc)("appTranslate","modal_git"))},dependencies:[Vt,Xt,ai],encapsulation:2})};var lu=class n{static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-services-section"]],decls:142,vars:9,consts:[["id","services",1,"section","services-section"],[1,"services-head","reveal-right"],[1,"services-title",3,"appTranslateHtml"],[1,"italic-accent"],[1,"services-grid","reveal-left"],[1,"service-card"],[1,"service-card-spot"],[1,"service-card-ghost"],[1,"service-card-num"],[1,"service-card-icon"],[1,"fa-solid","fa-server","service-icon-emoji"],[1,"service-icon-ring"],[1,"service-card-name",3,"appTranslate"],[1,"service-card-desc",3,"appTranslate"],[1,"service-card-tags"],[1,"service-tag"],[1,"service-card-spot",2,"--spot-c","var(--accent-2)"],[1,"fa-solid","fa-database","service-icon-emoji"],[1,"fa-brands","fa-docker","service-icon-emoji"],[1,"fa-solid","fa-puzzle-piece","service-icon-emoji"]],template:function(t,i){t&1&&(d(0,`
    `),b(1,"section",0),d(2,`
      `),b(3,"div",1),d(4,`
        `),b(5,"h2",2),d(6,"Services & "),b(7,"span",3),d(8,"capabilities."),w()(),d(9,`
      `),w(),d(10,`
      `),b(11,"div",4),d(12,`
        `),b(13,"div",5),d(14,`
          `),Q(15,"div",6),d(16,`
          `),b(17,"div",7),d(18,"01"),w(),d(19,`
          `),b(20,"div",8),d(21,"01"),w(),d(22,`
          `),b(23,"div",9),Q(24,"i",10),d(25,`
            `),Q(26,"div",11),d(27,`
          `),w(),d(28,`
          `),b(29,"div",12),d(30,"Backend Dev"),w(),d(31,`
          `),b(32,"div",13),d(33,"Building robust, scalable REST APIs using ASP.NET Core with clean architecture."),w(),d(34,`
          `),b(35,"div",14),d(36,`
            `),b(37,"div",15),d(38,".NET"),w(),d(39,`
            `),b(40,"div",15),d(41,"C#"),w(),d(42,`
          `),w(),d(43,`
        `),w(),d(44,`
        `),b(45,"div",5),d(46,`
          `),Q(47,"div",16),d(48,`
          `),b(49,"div",7),d(50,"02"),w(),d(51,`
          `),b(52,"div",8),d(53,"02"),w(),d(54,`
          `),b(55,"div",9),Q(56,"i",17),d(57,`
            `),Q(58,"div",11),d(59,`
          `),w(),d(60,`
          `),b(61,"div",12),d(62,"Database"),w(),d(63,`
          `),b(64,"div",13),d(65,"Designing optimized SQL Server schemas, stored procedures for high-performance."),w(),d(66,`
          `),b(67,"div",14),d(68,`
            `),b(69,"div",15),d(70,"SQL Server"),w(),d(71,`
            `),b(72,"div",15),d(73,"T-SQL"),w(),d(74,`
          `),w(),d(75,`
        `),w(),d(76,`
        `),b(77,"div",5),d(78,`
          `),Q(79,"div",6),d(80,`
          `),b(81,"div",7),d(82,"03"),w(),d(83,`
          `),b(84,"div",8),d(85,"03"),w(),d(86,`
          `),b(87,"div",9),Q(88,"i",18),d(89,`
            `),Q(90,"div",11),d(91,`
          `),w(),d(92,`
          `),b(93,"div",12),d(94,"DevOps"),w(),d(95,`
          `),b(96,"div",13),d(97,"Containerizing applications with Docker and managing releases via GitHub workflows."),w(),d(98,`
          `),b(99,"div",14),d(100,`
            `),b(101,"div",15),d(102,"Docker"),w(),d(103,`
            `),b(104,"div",15),d(105,"Git"),w(),d(106,`
          `),w(),d(107,`
        `),w(),d(108,`
        `),b(109,"div",5),d(110,`
          `),Q(111,"div",16),d(112,`
          `),b(113,"div",7),d(114,"04"),w(),d(115,`
          `),b(116,"div",8),d(117,"04"),w(),d(118,`
          `),b(119,"div",9),Q(120,"i",19),d(121,`
            `),Q(122,"div",11),d(123,`
          `),w(),d(124,`
          `),b(125,"div",12),d(126,"Integration"),w(),d(127,`
          `),b(128,"div",13),d(129,"Integrating backend APIs with front-end interfaces using EF Core and modern patterns."),w(),d(130,`
          `),b(131,"div",14),d(132,`
            `),b(133,"div",15),d(134,"EF Core"),w(),d(135,`
            `),b(136,"div",15),d(137,"REST"),w(),d(138,`
          `),w(),d(139,`
        `),w(),d(140,`
      `),w(),d(141,`
    `),w()),t&2&&(Z(5),oe("appTranslateHtml","services_title"),Z(24),oe("appTranslate","srv1_name"),Z(3),oe("appTranslate","srv1_desc"),Z(29),oe("appTranslate","srv2_name"),Z(3),oe("appTranslate","srv2_desc"),Z(29),oe("appTranslate","srv3_name"),Z(3),oe("appTranslate","srv3_desc"),Z(29),oe("appTranslate","srv4_name"),Z(3),oe("appTranslate","srv4_desc"))},dependencies:[Vt,Xt],encapsulation:2})};var aR=2200,uu=class n{language=ce(cn);toast=ce(qi);email=su.email;copyState=It(null);resetTimer;copyLabel=Ft(()=>this.copyState()??this.language.translate("connect_copy_val")??"Click to copy");ngOnDestroy(){clearTimeout(this.resetTimer)}async copyEmail(){let e=this.language.lang();try{await navigator.clipboard.writeText(this.email),this.copyState.set(e==="ar"?"\u062A\u0645 \u0627\u0644\u0646\u0633\u062E!":e==="de"?"Kopiert!":"Copied!"),this.toast.show(this.language.translate("toast_email_copied")??"Email copied to clipboard!"),clearTimeout(this.resetTimer),this.resetTimer=setTimeout(()=>this.copyState.set(null),aR)}catch{let t=e==="ar"?"\u062A\u0639\u0630\u0631 \u0646\u0633\u062E \u0627\u0644\u0628\u0631\u064A\u062F.":e==="de"?"Kopieren fehlgeschlagen.":"Failed to copy email.";this.toast.show(t)}}static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-contact-section"]],decls:178,vars:11,consts:[["id","contact",1,"contact","reveal-left"],[1,"contact-grid"],[1,"contact-left"],[1,"contact-title",3,"appTranslateHtml"],[1,"italic-accent"],[1,"contact-socials"],["href","https://www.linkedin.com/in/nancy-ahmed-/","target","_blank",1,"contact-social"],[1,"contact-social-icon"],[1,"fa-brands","fa-linkedin-in"],[1,"contact-social-text"],[1,"contact-social-label",3,"appTranslate"],[1,"contact-social-val"],[1,"contact-social-arrow"],[1,"fa-solid","fa-arrow-right"],["href","https://github.com/nancyahmedzzz","target","_blank",1,"contact-social"],[1,"fa-brands","fa-github"],[1,"connect-card"],[1,"connect-card-title"],[1,"connect-card-bar",2,"width","24px","background","#3b82f6"],[3,"appTranslate"],["href","https://www.linkedin.com/in/nancy-ahmed-/","target","_blank",1,"connect-row","connect-row-wide",2,"margin-bottom","12px"],[1,"connect-row-glow"],[1,"connect-row-sweep"],[1,"connect-row-main"],[1,"connect-row-icon-wrap",2,"--brand","#0a66c2"],[1,"fa-brands","fa-linkedin-in","connect-row-icon"],[1,"connect-row-text"],[1,"connect-row-label",3,"appTranslate"],[1,"connect-row-val",3,"appTranslate"],[1,"connect-grid"],["href","mailto:nancy.ahmed.abdelgawad@gmail.com",1,"connect-row","connect-row-small"],[1,"connect-row-icon-wrap","connect-row-icon-wrap-sm",2,"--brand","#ea4335"],[1,"fa-regular","fa-envelope","connect-row-icon","connect-row-icon-sm"],[1,"connect-row-label","connect-row-label-sm",3,"appTranslate"],[1,"connect-row-val","connect-row-val-sm"],["href","./data/CV.pdf","target","_blank",1,"connect-row","connect-row-small"],[1,"connect-row-icon-wrap","connect-row-icon-wrap-sm",2,"--brand","#25d366"],[1,"fa-regular","fa-file-pdf","connect-row-icon","connect-row-icon-sm"],[1,"connect-row-val","connect-row-val-sm",3,"appTranslate"],["id","copyBtn",1,"connect-row","connect-row-small",2,"cursor","pointer",3,"click"],[1,"connect-row-icon-wrap","connect-row-icon-wrap-sm",2,"--brand","#14b8a6"],[1,"fa-solid","fa-copy","connect-row-icon","connect-row-icon-sm"],["id","copyBtnVal",1,"connect-row-val","connect-row-val-sm"],["href","https://github.com/nancyahmedzzz","target","_blank",1,"connect-row","connect-row-small"],[1,"connect-row-icon-wrap","connect-row-icon-wrap-sm",2,"--brand","#ffffff"],[1,"fa-brands","fa-github","connect-row-icon","connect-row-icon-sm"],[1,"connect-row-label","connect-row-label-sm"]],template:function(t,i){t&1&&(d(0,"    "),b(1,"section",0),d(2,`
      `),b(3,"div",1),d(4,`
        `),b(5,"div",2),d(6,`
          `),b(7,"h2",3),d(8,"Have a project? "),Q(9,"br"),b(10,"span",4),d(11,"Let's talk."),w()(),d(12,`
          `),b(13,"div",5),d(14,`
            `),b(15,"a",6),d(16,`
              `),b(17,"div",7),Q(18,"i",8),w(),d(19,`
              `),b(20,"div",9),d(21,`
                `),b(22,"div",10),d(23,"Professional Network"),w(),d(24,`
                `),b(25,"div",11),d(26,"LinkedIn"),w(),d(27,`
              `),w(),d(28,`
              `),b(29,"div",12),Q(30,"i",13),w(),d(31,`
            `),w(),d(32,`
            `),b(33,"a",14),d(34,`
              `),b(35,"div",7),Q(36,"i",15),w(),d(37,`
              `),b(38,"div",9),d(39,`
                `),b(40,"div",10),d(41,"Code Repository"),w(),d(42,`
                `),b(43,"div",11),d(44,"GitHub"),w(),d(45,`
              `),w(),d(46,`
              `),b(47,"div",12),Q(48,"i",13),w(),d(49,`
            `),w(),d(50,`
          `),w(),d(51,`
        `),w(),d(52,`
        `),b(53,"div",16),d(54,`
          `),b(55,"div",17),d(56,`
            `),Q(57,"div",18),d(58," "),b(59,"span",19),d(60,"Connect With Me"),w(),d(61,`
          `),w(),d(62,`

          `),b(63,"a",20),d(64,`
            `),Q(65,"div",21),d(66,`
            `),Q(67,"div",22),d(68,`
            `),b(69,"div",23),d(70,`
              `),b(71,"div",24),Q(72,"i",25),w(),d(73,`
              `),b(74,"div",26),d(75,`
                `),b(76,"div",27),d(77,"Let's Connect"),w(),d(78,`
                `),b(79,"div",28),d(80,"on LinkedIn"),w(),d(81,`
              `),w(),d(82,`
            `),w(),d(83,`
          `),w(),d(84,`

          `),b(85,"div",29),d(86,`
            `),b(87,"a",30),d(88,`
              `),Q(89,"div",21),d(90,`
              `),Q(91,"div",22),d(92,`
              `),b(93,"div",23),d(94,`
                `),b(95,"div",31),Q(96,"i",32),w(),d(97,`
                `),b(98,"div",26),d(99,`
                  `),b(100,"div",33),d(101,"Email"),w(),d(102,`
                  `),b(103,"div",34),d(104,"nancy.ahmed..."),w(),d(105,`
                `),w(),d(106,`
              `),w(),d(107,`
            `),w(),d(108,`

            `),b(109,"a",35),d(110,`
              `),Q(111,"div",21),d(112,`
              `),Q(113,"div",22),d(114,`
              `),b(115,"div",23),d(116,`
                `),b(117,"div",36),Q(118,"i",37),w(),d(119,`
                `),b(120,"div",26),d(121,`
                  `),b(122,"div",33),d(123,"Resume"),w(),d(124,`
                  `),b(125,"div",38),d(126,"Download CV"),w(),d(127,`
                `),w(),d(128,`
              `),w(),d(129,`
            `),w(),d(130,`

            `),b(131,"div",39),qt("click",function(){return i.copyEmail()}),d(132,`
              `),Q(133,"div",21),d(134,`
              `),Q(135,"div",22),d(136,`
              `),b(137,"div",23),d(138,`
                `),b(139,"div",40),Q(140,"i",41),w(),d(141,`
                `),b(142,"div",26),d(143,`
                  `),b(144,"div",33),d(145,"Copy Email"),w(),d(146,`
                  `),b(147,"div",42),d(148),w(),d(149,`
                `),w(),d(150,`
              `),w(),d(151,`
            `),w(),d(152,`

            `),b(153,"a",43),d(154,`
              `),Q(155,"div",21),d(156,`
              `),Q(157,"div",22),d(158,`
              `),b(159,"div",23),d(160,`
                `),b(161,"div",44),Q(162,"i",45),w(),d(163,`
                `),b(164,"div",26),d(165,`
                  `),b(166,"div",46),d(167,"GitHub"),w(),d(168,`
                  `),b(169,"div",34),d(170,"@nancyahmedzzz"),w(),d(171,`
                `),w(),d(172,`
              `),w(),d(173,`
            `),w(),d(174,`
          `),w(),d(175,`
        `),w(),d(176,`
      `),w(),d(177,`
    `),w()),t&2&&(Z(7),oe("appTranslateHtml","contact_title"),Z(15),oe("appTranslate","contact_linkedin_lbl"),Z(18),oe("appTranslate","contact_github_lbl"),Z(19),oe("appTranslate","contact_connect"),Z(17),oe("appTranslate","connect_linkedin"),Z(3),oe("appTranslate","connect_on_linkedin"),Z(21),oe("appTranslate","connect_email"),Z(22),oe("appTranslate","connect_resume"),Z(3),oe("appTranslate","connect_cv_dl"),Z(19),oe("appTranslate","connect_copy_lbl"),Z(4),Wt(i.copyLabel()))},dependencies:[Vt,Xt],encapsulation:2})};var du=class n{static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-site-footer"]],decls:38,vars:4,consts:[[1,"footer"],[1,"footer-kicker",3,"appTranslate"],["href","mailto:nancy.ahmed.abdelgawad@gmail.com",1,"footer-big"],[3,"appTranslateHtml"],[1,"italic-accent"],[1,"footer-big-arrow"],[1,"fa-solid","fa-arrow-right"],[1,"hero-socials",2,"justify-content","center","margin","40px 0 20px"],["href","https://github.com/nancyahmedzzz","target","_blank","title","GitHub",1,"hero-social"],[1,"fa-brands","fa-github"],["href","https://www.linkedin.com/in/nancy-ahmed-/","target","_blank","title","LinkedIn",1,"hero-social"],[1,"fa-brands","fa-linkedin-in"],["href","./data/CV.pdf","target","_blank","title","Resume",1,"hero-social"],[1,"fa-regular","fa-file-pdf"],[1,"footer-row","footer-flex-row"],[1,"footer-rights",3,"appTranslate"],[1,"footer-location",3,"appTranslate"]],template:function(t,i){t&1&&(d(0,"    "),b(1,"footer",0),d(2,`
      `),b(3,"div",1),d(4,"HAVE AN IDEA FOR A PROJECT?"),w(),d(5,`
      `),b(6,"a",2),d(7,`
        `),b(8,"span",3),d(9,"Let's "),b(10,"span",4),d(11,"build."),w()(),d(12,`
        `),b(13,"div",5),Q(14,"i",6),w(),d(15,`
      `),w(),d(16,`
      `),b(17,"div",7),d(18,`
        `),b(19,"a",8),Q(20,"i",9),w(),d(21,`
        `),b(22,"a",10),Q(23,"i",11),w(),d(24,`
        `),b(25,"a",12),Q(26,"i",13),w(),d(27,`
      `),w(),d(28,`
      `),b(29,"div",14),d(30,`
        `),b(31,"div",15),d(32,"\xA9 2026 NANCY AHMED. ALL RIGHTS RESERVED."),w(),d(33,`
        `),b(34,"div",16),d(35,"EGYPT, CAIRO"),w(),d(36,`
      `),w(),d(37,`
    `),w()),t&2&&(Z(3),oe("appTranslate","footer_kicker"),Z(5),oe("appTranslateHtml","footer_build"),Z(23),oe("appTranslate","footer_rights"),Z(3),oe("appTranslate","footer_location"))},dependencies:[Vt,Xt],encapsulation:2})};var fu=class n{toast=ce(qi);static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-toast"]],decls:4,vars:3,consts:[["id","toast","role","status","aria-live","polite",1,"toast"]],template:function(t,i){t&1&&(d(0,`
    `),Ae(1,"div",0),d(2),De(),d(3,`
  `)),t&2&&(Z(),Pt("show",i.toast.visible()),Z(),zs(`
      `,i.toast.message(),`
    `))},encapsulation:2})};var cR=300,hu=class n{isVisible=It(!1);constructor(){window.addEventListener("scroll",this.onScroll,{passive:!0}),this.onScroll()}ngOnDestroy(){window.removeEventListener("scroll",this.onScroll)}scrollToTop(){window.scrollTo({top:0,behavior:"smooth"})}onScroll=()=>{this.isVisible.set(window.scrollY>cR)};static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-scroll-top"]],decls:6,vars:3,consts:[["id","scrollTop","aria-label","Scroll to top",1,"scroll-top",3,"click","appTranslateAria"],[1,"fa-solid","fa-arrow-up"]],template:function(t,i){t&1&&(d(0,`
    `),b(1,"button",0),qt("click",function(){return i.scrollToTop()}),d(2,`
      `),Q(3,"i",1),d(4,`
    `),w(),d(5,`
  `)),t&2&&(Z(),Pt("is-visible",i.isVisible()),oe("appTranslateAria","scroll_top_aria"))},dependencies:[ai],encapsulation:2})};var lR=50,uR=100,pu=class n{document=ce(ht);reveal=ce(Wc);clickSound=ce(Po);ngAfterViewInit(){setTimeout(()=>this.reveal.revealAboveTheFold(this.document.body,uR),lR),this.reveal.observe(this.document.body),this.clickSound.listenForClicks()}static \u0275fac=function(t){return new(t||n)};static \u0275cmp=$e({type:n,selectors:[["app-root"]],decls:33,vars:0,consts:[["id","appMain",1,"app","ready",2,"opacity","1","position","relative","z-index","2"]],template:function(t,i){t&1&&(Q(0,"app-space-background"),d(1,`
`),Q(2,"app-astrolabe-deco"),d(3,`
`),Q(4,"app-top-controls"),d(5,`
`),Q(6,"app-site-nav"),d(7,`

`),b(8,"main",0),d(9,`
  `),Q(10,"app-hero-section"),d(11,`
  `),Q(12,"app-about-section"),d(13,`
  `),Q(14,"app-skills-marquee"),d(15,`
  `),Q(16,"app-experience-section"),d(17,`
  `),Q(18,"app-projects-section"),d(19,`
  `),Q(20,"app-services-section"),d(21,`
  `),Q(22,"app-contact-section"),d(23,`
  `),Q(24,"app-site-footer"),d(25,`
`),w(),d(26,`

`),Q(27,"app-project-modal"),d(28,`
`),Q(29,"app-toast"),d(30,`
`),Q(31,"app-scroll-top"),d(32,`
`))},dependencies:[$c,qc,Yc,Zc,Jc,iu,ru,ou,au,cu,lu,uu,du,fu,hu],encapsulation:2})};uh(pu,A_).catch(n=>console.error(n));
