import React, { useCallback, useEffect, useId, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { Info } from 'lucide-react'

const TOOLTIP_WIDTH = 288
const VIEWPORT_PADDING = 12
const GAP = 8

/**
 * Reusable, portal-based information note popover.
 * Works via hover, keyboard focus, or click/tap without being clipped by
 * parent cards that use `overflow-hidden` or CSS `contain: layout`.
 */
export default function InfoTooltip({
  title,
  description,
  scale = [],
  details = [],
  ariaLabel,
  iconClassName = '',
}) {
  const [open, setOpen] = useState(false)
  const [pinned, setPinned] = useState(false)
  const [pos, setPos] = useState(null)

  const triggerRef = useRef(null)
  const popoverRef = useRef(null)
  const closeTimerRef = useRef(null)
  const tooltipId = useId()

  const clearCloseTimer = useCallback(() => {
    if (closeTimerRef.current) {
      clearTimeout(closeTimerRef.current)
      closeTimerRef.current = null
    }
  }, [])

  const updatePosition = useCallback(() => {
    const el = triggerRef.current
    if (!el) return
    const rect = el.getBoundingClientRect()
    const vw = window.innerWidth
    const vh = window.innerHeight
    const popHeight = popoverRef.current?.offsetHeight || 220

    const spaceBelow = vh - rect.bottom
    const placeAbove = spaceBelow < popHeight + GAP + VIEWPORT_PADDING && rect.top > spaceBelow

    const top = placeAbove
      ? Math.max(VIEWPORT_PADDING, rect.top - popHeight - GAP)
      : Math.min(vh - popHeight - VIEWPORT_PADDING, rect.bottom + GAP)

    const preferredLeft = rect.left + rect.width / 2 - TOOLTIP_WIDTH / 2
    const left = Math.max(
      VIEWPORT_PADDING,
      Math.min(vw - TOOLTIP_WIDTH - VIEWPORT_PADDING, preferredLeft)
    )

    const arrowLeft = Math.max(
      14,
      Math.min(TOOLTIP_WIDTH - 14, rect.left + rect.width / 2 - left)
    )

    setPos({ top, left, arrowLeft, placeAbove })
  }, [])

  useEffect(() => {
    if (!open) return
    updatePosition()
    const raf = requestAnimationFrame(updatePosition)

    const handleScrollOrResize = () => updatePosition()
    const handleKeyDown = (e) => {
      if (e.key === 'Escape') {
        setOpen(false)
        setPinned(false)
      }
    }
    const handlePointerDown = (e) => {
      if (
        triggerRef.current?.contains(e.target) ||
        popoverRef.current?.contains(e.target)
      ) {
        return
      }
      setOpen(false)
      setPinned(false)
    }

    window.addEventListener('scroll', handleScrollOrResize, true)
    window.addEventListener('resize', handleScrollOrResize)
    document.addEventListener('keydown', handleKeyDown)
    document.addEventListener('mousedown', handlePointerDown)
    document.addEventListener('touchstart', handlePointerDown, { passive: true })

    return () => {
      cancelAnimationFrame(raf)
      window.removeEventListener('scroll', handleScrollOrResize, true)
      window.removeEventListener('resize', handleScrollOrResize)
      document.removeEventListener('keydown', handleKeyDown)
      document.removeEventListener('mousedown', handlePointerDown)
      document.removeEventListener('touchstart', handlePointerDown)
    }
  }, [open, updatePosition])

  useEffect(() => () => clearCloseTimer(), [clearCloseTimer])

  const handleMouseEnter = () => {
    clearCloseTimer()
    setOpen(true)
  }

  const handleMouseLeave = () => {
    if (pinned) return
    clearCloseTimer()
    closeTimerRef.current = setTimeout(() => {
      setOpen(false)
    }, 120)
  }

  const handleClick = (e) => {
    e.stopPropagation()
    clearCloseTimer()
    setPinned((prev) => {
      const next = !prev
      setOpen(next)
      return next
    })
  }

  const popover =
    open && typeof document !== 'undefined'
      ? createPortal(
          <div
            ref={popoverRef}
            id={tooltipId}
            role="tooltip"
            onMouseEnter={handleMouseEnter}
            onMouseLeave={handleMouseLeave}
            style={{
              position: 'fixed',
              top: pos ? `${pos.top}px` : '-9999px',
              left: pos ? `${pos.left}px` : '-9999px',
              width: `${TOOLTIP_WIDTH}px`,
              zIndex: 9999,
              visibility: pos ? 'visible' : 'hidden',
            }}
            className="rounded-xl border border-slate-200 bg-white p-3.5 text-left shadow-2xl ring-1 ring-slate-900/10"
          >
            {pos && (
              <span
                style={{ left: `${pos.arrowLeft}px` }}
                className={`pointer-events-none absolute h-2.5 w-2.5 -translate-x-1/2 rotate-45 border-slate-200 bg-white ${
                  pos.placeAbove
                    ? '-bottom-1.5 border-b border-r'
                    : '-top-1.5 border-l border-t'
                }`}
              />
            )}

            {title && (
              <div className="flex items-center gap-1.5 text-xs font-extrabold text-slate-900">
                <Info className="h-3.5 w-3.5 shrink-0 text-blue-600" />
                <span>{title}</span>
              </div>
            )}

            {description && (
              <p className="mt-1.5 text-[11px] leading-relaxed text-slate-700">
                {description}
              </p>
            )}

            {scale.length > 0 && (
              <div className="mt-2.5 border-t border-slate-100 pt-2">
                <div className="mb-1.5 text-[10px] font-bold uppercase tracking-wide text-slate-500">
                  Değerlendirme Aralığı
                </div>
                <div className="space-y-1">
                  {scale.map((item, idx) => (
                    <div
                      key={idx}
                      className="flex items-center justify-between gap-2 text-[11px]"
                    >
                      <span className="inline-flex items-center gap-1.5 font-semibold text-slate-800">
                        <span className={`h-2 w-2 shrink-0 rounded-full ${item.dot}`} />
                        {item.label}
                      </span>
                      <span className="font-mono text-[10px] font-semibold text-slate-600">
                        {item.range}
                      </span>
                    </div>
                  ))}
                </div>
              </div>
            )}

            {details.length > 0 && (
              <div className="mt-2.5 space-y-1.5 border-t border-slate-100 pt-2">
                {details.map((item, idx) => (
                  <div key={idx} className="text-[11px] leading-snug text-slate-700">
                    <span className="font-bold text-slate-900">{item.term}:</span>{' '}
                    <span>{item.text}</span>
                  </div>
                ))}
              </div>
            )}
          </div>,
          document.body
        )
      : null

  return (
    <>
      <button
        ref={triggerRef}
        type="button"
        aria-label={ariaLabel || `${title || 'Bilgi'} hakkında bilgi`}
        aria-expanded={open}
        aria-describedby={open ? tooltipId : undefined}
        onMouseEnter={handleMouseEnter}
        onMouseLeave={handleMouseLeave}
        onFocus={handleMouseEnter}
        onBlur={handleMouseLeave}
        onClick={handleClick}
        className={`inline-flex h-4 w-4 shrink-0 items-center justify-center rounded-full text-slate-400 transition-colors hover:bg-slate-100 hover:text-slate-700 focus:outline-none focus:ring-2 focus:ring-blue-200 ${
          open ? 'bg-blue-50 text-blue-600' : ''
        } ${iconClassName}`}
      >
        <Info className="h-3.5 w-3.5" />
      </button>
      {popover}
    </>
  )
}
