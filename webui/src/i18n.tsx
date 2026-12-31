import { createInstance } from 'i18next'
import { createContext, type ReactNode, useCallback, useContext, useEffect, useMemo, useState } from 'react'
import { I18nextProvider, useTranslation } from 'react-i18next'
import en from './locales/en.json'
import zh from './locales/zh-CN.json'

export const dictionaries = { 'zh-CN': zh, en }
export type Locale = keyof typeof dictionaries
export type Language = Locale | 'auto'
export type Key = keyof typeof en
export type Translate = (key: Key, values?: Record<string, string | number>) => string

/** A supported host choice wins over the browser language list. */
export function resolveLocale(language: Language, browser: readonly string[]): Locale {
  if (language !== 'auto') return language
  for (const value of browser) {
    if (/^zh(?:-|$)/i.test(value)) return 'zh-CN'
    if (/^en(?:-|$)/i.test(value)) return 'en'
  }
  return 'en'
}

const preference = createContext<{ language: Language; select: (value: Language) => void }>({
  language: 'auto',
  select: () => {},
})
export function LocaleProvider({ children }: { children: ReactNode }) {
  const [language, select] = useState<Language>(() => {
    const lang = new URLSearchParams(location.search).get('lang')
    return lang === 'zh-CN' || lang === 'en' ? lang : 'auto'
  })
  const [instance] = useState(() => {
    // Isolated resources avoid touching a host application's i18next instance.
    const i = createInstance()
    void i.init({
      lng: resolveLocale(language, navigator.languages),
      fallbackLng: 'en',
      resources: { en: { translation: en }, 'zh-CN': { translation: zh } },
      supportedLngs: ['en', 'zh-CN'],
      load: 'currentOnly',
      keySeparator: false,
      nsSeparator: false,
      interpolation: { escapeValue: false },
      initAsync: false,
    })
    return i
  })
  useEffect(() => {
    const update = () => {
      const locale = resolveLocale(language, navigator.languages)
      document.documentElement.lang = locale
      if (instance.language !== locale) void instance.changeLanguage(locale)
    }
    update()
    window.addEventListener('languagechange', update)
    return () => window.removeEventListener('languagechange', update)
  }, [instance, language])
  const value = useMemo(() => ({ language, select }), [language])
  return (
    <I18nextProvider i18n={instance}>
      <preference.Provider value={value}>{children}</preference.Provider>
    </I18nextProvider>
  )
}

function createFormatters(locale: Locale) {
  const nf = new Intl.NumberFormat(locale)
  const decimal = new Intl.NumberFormat(locale, { minimumFractionDigits: 1, maximumFractionDigits: 1 })
  const full = new Intl.DateTimeFormat(locale, {
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  })
  const short = new Intl.DateTimeFormat(locale, { hour: '2-digit', minute: '2-digit', hourCycle: 'h23' })
  const unit = (name: string) =>
    new Intl.NumberFormat(locale, { style: 'unit', unit: name, unitDisplay: 'short' }).format
  const ms = unit('millisecond'),
    sec = unit('second'),
    min = unit('minute'),
    hour = unit('hour')
  return {
    number: nf.format,
    decimal: decimal.format,
    minutes: min,
    stamp: (value: string | number | undefined | null) =>
      value == null ? '—' : full.format(new Date(value)),
    time: (value: string | number) => short.format(new Date(value)),
    duration: (n: number | null | undefined) => {
      if (n == null) return '—'
      if (n < 1000) return ms(Math.max(0, n))
      const s = Math.floor(n / 1000)
      if (s < 60) return sec(s)
      const rem = s < 3600 ? s % 60 : Math.floor(s / 60) % 60
      const whole = s < 3600 ? min(Math.floor(s / 60)) : hour(Math.floor(s / 3600))
      return rem ? `${whole} ${s < 3600 ? sec(rem) : min(rem)}` : whole
    },
  }
}

export function useLocale() {
  const { language, select } = useContext(preference)
  const { t: translate, i18n } = useTranslation()
  const t = useCallback<Translate>((key, options) => translate(key, options ?? {}), [translate])
  const locale = i18n.language === 'zh-CN' ? 'zh-CN' : 'en'
  const fmt = useMemo(() => createFormatters(locale), [locale])
  return { language, select, t, fmt, locale }
}

export function LanguagePicker() {
  const { language, select, t } = useLocale()
  return (
    <label className="select language-picker">
      <select
        aria-label={t('appearance.language')}
        value={language}
        onChange={(event) => select(event.target.value as Language)}
      >
        <option value="auto">{t('appearance.autoLanguage')}</option>
        <option value="zh-CN" lang="zh-CN">
          简体中文
        </option>
        <option value="en" lang="en">
          English
        </option>
      </select>
    </label>
  )
}
