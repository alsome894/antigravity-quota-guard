"""Pure Win32 ctypes native Windows system tray icon (zero third-party tray dependencies)."""

from __future__ import annotations

import ctypes
import ctypes.wintypes as wt
import os
import struct
import threading
from pathlib import Path
from typing import Callable

if os.name == "nt":
    user32 = ctypes.windll.user32
    shell32 = ctypes.windll.shell32
    kernel32 = ctypes.windll.kernel32
    gdi32 = ctypes.windll.gdi32

    LRESULT = ctypes.c_ssize_t
    WPARAM = ctypes.c_size_t
    LPARAM = ctypes.c_ssize_t
    WNDPROC = ctypes.WINFUNCTYPE(LRESULT, wt.HWND, wt.UINT, WPARAM, LPARAM)

    WM_USER = 0x0400
    WM_TRAYICON = WM_USER + 20
    WM_COMMAND = 0x0111
    WM_DESTROY = 0x0002
    WM_LBUTTONDBLCLK = 0x0203
    WM_LBUTTONUP = 0x0202
    WM_RBUTTONUP = 0x0205
    WM_APP_UPDATE = WM_USER + 21
    WM_APP_BALLOON = WM_USER + 22

    NIM_ADD = 0x00000000
    NIM_MODIFY = 0x00000001
    NIM_DELETE = 0x00000002

    NIF_MESSAGE = 0x00000001
    NIF_ICON = 0x00000002
    NIF_TIP = 0x00000004
    NIF_INFO = 0x00000010

    NIIF_INFO = 0x00000001
    NIIF_WARNING = 0x00000002
    NIIF_ERROR = 0x00000003

    IMAGE_ICON = 1
    LR_LOADFROMFILE = 0x00000010
    LR_DEFAULTSIZE = 0x00000040

    TPM_RIGHTBUTTON = 0x0002
    TPM_BOTTOMALIGN = 0x0020
    MF_STRING = 0x0000
    MF_SEPARATOR = 0x0800

    class WNDCLASSEXW(ctypes.Structure):
        _fields_ = [
            ("cbSize", wt.UINT),
            ("style", wt.UINT),
            ("lpfnWndProc", WNDPROC),
            ("cbClsExtra", ctypes.c_int),
            ("cbWndExtra", ctypes.c_int),
            ("hInstance", wt.HINSTANCE),
            ("hIcon", wt.HICON),
            ("hCursor", wt.HANDLE),
            ("hbrBackground", wt.HBRUSH),
            ("lpszMenuName", wt.LPCWSTR),
            ("lpszClassName", wt.LPCWSTR),
            ("hIconSm", wt.HICON),
        ]

    class GUID(ctypes.Structure):
        _fields_ = [
            ("Data1", wt.DWORD),
            ("Data2", wt.WORD),
            ("Data3", wt.WORD),
            ("Data4", ctypes.c_ubyte * 8),
        ]

    class NOTIFYICONDATAW(ctypes.Structure):
        _fields_ = [
            ("cbSize", wt.DWORD),
            ("hWnd", wt.HWND),
            ("uID", wt.UINT),
            ("uFlags", wt.UINT),
            ("uCallbackMessage", wt.UINT),
            ("hIcon", wt.HICON),
            ("szTip", wt.WCHAR * 128),
            ("dwState", wt.DWORD),
            ("dwStateMask", wt.DWORD),
            ("szInfo", wt.WCHAR * 256),
            ("uTimeoutOrVersion", wt.UINT),
            ("szInfoTitle", wt.WCHAR * 64),
            ("dwInfoFlags", wt.DWORD),
            ("guidItem", GUID),
            ("hBalloonIcon", wt.HICON),
        ]

    user32.DefWindowProcW.argtypes = [wt.HWND, wt.UINT, WPARAM, LPARAM]
    user32.DefWindowProcW.restype = LRESULT
    user32.RegisterClassExW.argtypes = [ctypes.POINTER(WNDCLASSEXW)]
    user32.RegisterClassExW.restype = wt.ATOM
    user32.CreateWindowExW.argtypes = [
        wt.DWORD, wt.LPCWSTR, wt.LPCWSTR, wt.DWORD,
        ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_int,
        wt.HWND, wt.HMENU, wt.HINSTANCE, wt.LPVOID,
    ]
    user32.CreateWindowExW.restype = wt.HWND
    user32.LoadImageW.argtypes = [wt.HINSTANCE, wt.LPCWSTR, wt.UINT, ctypes.c_int, ctypes.c_int, wt.UINT]
    user32.LoadImageW.restype = wt.HANDLE
    user32.DestroyIcon.argtypes = [wt.HICON]
    user32.DestroyIcon.restype = wt.BOOL
    user32.CreatePopupMenu.restype = wt.HMENU
    user32.AppendMenuW.argtypes = [wt.HMENU, wt.UINT, ctypes.c_size_t, wt.LPCWSTR]
    user32.TrackPopupMenu.argtypes = [wt.HMENU, wt.UINT, ctypes.c_int, ctypes.c_int, ctypes.c_int, wt.HWND, wt.LPVOID]
    user32.DestroyMenu.argtypes = [wt.HMENU]
    user32.PostMessageW.argtypes = [wt.HWND, wt.UINT, WPARAM, LPARAM]
    shell32.Shell_NotifyIconW.argtypes = [wt.DWORD, ctypes.POINTER(NOTIFYICONDATAW)]
    shell32.Shell_NotifyIconW.restype = wt.BOOL


STATUS_COLORS = {
    "normal": (16, 185, 129),            # Emerald
    "warning": (245, 158, 11),           # Amber
    "sprint": (168, 85, 247),            # Purple
    "exhausted": (239, 68, 68),          # Red
    "account_exhausted": (220, 38, 38),  # Deep Red
    "idle": (100, 116, 139),             # Slate
}


def _generate_status_ico(path: Path, rgb: tuple[int, int, int]) -> None:
    """Create a crisp 32x32 circular status badge .ico (uses PIL if available, else raw RGBA ICO)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        from PIL import Image, ImageDraw  # type: ignore

        size = 64
        img = Image.new("RGBA", (size, size), (0, 0, 0, 0))
        draw = ImageDraw.Draw(img)
        # Outer dark slate circle + vivid status ring + inner glowing core
        draw.ellipse((2, 2, size - 3, size - 3), fill=(15, 23, 42, 255), outline=(*rgb, 255), width=7)
        draw.ellipse((20, 20, size - 21, size - 21), fill=(*rgb, 255))
        img.save(path, format="ICO", sizes=[(32, 32), (16, 16)])
        return
    except Exception:
        pass

    # Pure-Python fallback: valid 16x16 32-bit BGRA ICO
    w, h = 16, 16
    r, g, b = rgb
    pixels = bytearray()
    for y in range(h - 1, -1, -1):
        for x in range(w):
            dx = x - 7.5
            dy = y - 7.5
            dist = (dx * dx + dy * dy) ** 0.5
            if dist <= 4.0:
                pixels.extend([b, g, r, 255])
            elif dist <= 6.2:
                pixels.extend([42, 23, 15, 255])
            elif dist <= 7.5:
                pixels.extend([b, g, r, 255])
            else:
                pixels.extend([0, 0, 0, 0])
    and_mask = b"\x00" * (h * 4)
    bih = struct.pack("<IIIHHIIIIII", 40, w, h * 2, 1, 32, 0, len(pixels) + len(and_mask), 0, 0, 0, 0)
    bmp_data = bih + bytes(pixels) + and_mask
    ico_header = struct.pack("<HHH", 0, 1, 1)
    ico_entry = struct.pack("<BBBBHHII", w, h, 0, 0, 1, 32, len(bmp_data), 22)
    path.write_bytes(ico_header + ico_entry + bmp_data)


class NativeTrayIcon:
    """Windows native notification area icon with dynamic status color, tooltip, balloons & menu."""

    CMD_OPEN = 1001
    CMD_REFRESH = 1002
    CMD_LAUNCH_AGY = 1003
    CMD_TOGGLE_SESSION = 1004
    CMD_EXIT = 1005

    def __init__(
        self,
        icon_dir: Path,
        *,
        on_open: Callable[[], None],
        on_refresh: Callable[[], None],
        on_launch_agy: Callable[[], None],
        on_toggle_session: Callable[[], None],
        on_exit: Callable[[], None],
    ) -> None:
        self.icon_dir = icon_dir
        self.on_open = on_open
        self.on_refresh = on_refresh
        self.on_launch_agy = on_launch_agy
        self.on_toggle_session = on_toggle_session
        self.on_exit = on_exit

        self._hwnd = None
        self._thread: threading.Thread | None = None
        self._icons: dict[str, int] = {}
        self._current_status = "idle"
        self._current_tip = "Antigravity 额度管家 — 初始化中..."
        self._pending_balloon: tuple[str, str, str] | None = None
        self._lock = threading.Lock()
        self._wndproc_ref = None
        self._ready = threading.Event()

    def start(self) -> None:
        if os.name != "nt":
            return
        self._thread = threading.Thread(target=self._run_message_loop, name="Win32TrayThread", daemon=True)
        self._thread.start()
        self._ready.wait(timeout=3.0)

    def stop(self) -> None:
        if os.name != "nt" or not self._hwnd:
            return
        try:
            user32.PostMessageW(self._hwnd, WM_DESTROY, 0, 0)
        except Exception:
            pass

    def update(self, status: str, tooltip: str) -> None:
        if os.name != "nt":
            return
        with self._lock:
            self._current_status = status if status in STATUS_COLORS else "idle"
            self._current_tip = tooltip[:120]
            hwnd = self._hwnd
        if hwnd:
            user32.PostMessageW(hwnd, WM_APP_UPDATE, 0, 0)

    def show_balloon(self, title: str, message: str, level: str = "info") -> None:
        if os.name != "nt":
            return
        with self._lock:
            self._pending_balloon = (title[:60], message[:240], level)
            hwnd = self._hwnd
        if hwnd:
            user32.PostMessageW(hwnd, WM_APP_BALLOON, 0, 0)

    def _prepare_icons(self) -> None:
        self.icon_dir.mkdir(parents=True, exist_ok=True)
        for key, rgb in STATUS_COLORS.items():
            ico_path = self.icon_dir / f"tray_{key}.ico"
            if not ico_path.exists():
                _generate_status_ico(ico_path, rgb)
            hicon = user32.LoadImageW(None, str(ico_path), IMAGE_ICON, 32, 32, LR_LOADFROMFILE)
            if hicon:
                self._icons[key] = hicon

    def _apply_nid(self, action: int, balloon: tuple[str, str, str] | None = None) -> None:
        if not self._hwnd:
            return
        nid = NOTIFYICONDATAW()
        nid.cbSize = ctypes.sizeof(NOTIFYICONDATAW)
        nid.hWnd = self._hwnd
        nid.uID = 1
        nid.uCallbackMessage = WM_TRAYICON
        nid.hIcon = self._icons.get(self._current_status) or next(iter(self._icons.values()), None)
        nid.szTip = self._current_tip
        nid.uFlags = NIF_MESSAGE | NIF_ICON | NIF_TIP
        if balloon is not None:
            title, msg, level = balloon
            nid.uFlags |= NIF_INFO
            nid.szInfoTitle = title
            nid.szInfo = msg
            nid.dwInfoFlags = (
                NIIF_ERROR if level == "error" else NIIF_WARNING if level == "warning" else NIIF_INFO
            )
            nid.uTimeoutOrVersion = 6000
        shell32.Shell_NotifyIconW(action, ctypes.byref(nid))

    def _show_context_menu(self) -> None:
        hmenu = user32.CreatePopupMenu()
        if not hmenu:
            return
        user32.AppendMenuW(hmenu, MF_STRING, self.CMD_OPEN, "打开额度管家面板")
        user32.AppendMenuW(hmenu, MF_STRING, self.CMD_REFRESH, "立即刷新实时额度")
        user32.AppendMenuW(hmenu, MF_STRING, self.CMD_LAUNCH_AGY, "启动 Antigravity 官方客户端")
        user32.AppendMenuW(hmenu, MF_SEPARATOR, 0, None)
        user32.AppendMenuW(hmenu, MF_STRING, self.CMD_EXIT, "退出额度管家")

        pt = wt.POINT()
        user32.GetCursorPos(ctypes.byref(pt))
        user32.SetForegroundWindow(self._hwnd)
        user32.TrackPopupMenu(hmenu, TPM_RIGHTBUTTON | TPM_BOTTOMALIGN, pt.x, pt.y, 0, self._hwnd, None)
        user32.DestroyMenu(hmenu)

    def _run_message_loop(self) -> None:
        self._prepare_icons()
        hinst = kernel32.GetModuleHandleW(None)
        class_name = f"AntigravityQuotaGuardTray_{os.getpid()}"

        def _wndproc(hwnd, msg, wparam, lparam):
            if msg == WM_TRAYICON:
                ev = lparam & 0xFFFF
                if ev == WM_LBUTTONDBLCLK or ev == WM_LBUTTONUP:
                    threading.Thread(target=self.on_open, daemon=True).start()
                elif ev == WM_RBUTTONUP:
                    self._show_context_menu()
                return 0
            if msg == WM_COMMAND:
                cmd = wparam & 0xFFFF
                if cmd == self.CMD_OPEN:
                    threading.Thread(target=self.on_open, daemon=True).start()
                elif cmd == self.CMD_REFRESH:
                    threading.Thread(target=self.on_refresh, daemon=True).start()
                elif cmd == self.CMD_LAUNCH_AGY:
                    threading.Thread(target=self.on_launch_agy, daemon=True).start()
                elif cmd == self.CMD_TOGGLE_SESSION:
                    threading.Thread(target=self.on_toggle_session, daemon=True).start()
                elif cmd == self.CMD_EXIT:
                    threading.Thread(target=self.on_exit, daemon=True).start()
                return 0
            if msg == WM_APP_UPDATE:
                with self._lock:
                    self._apply_nid(NIM_MODIFY)
                return 0
            if msg == WM_APP_BALLOON:
                with self._lock:
                    b = self._pending_balloon
                    self._pending_balloon = None
                    if b:
                        self._apply_nid(NIM_MODIFY, balloon=b)
                return 0
            if msg == WM_DESTROY:
                self._apply_nid(NIM_DELETE)
                user32.PostQuitMessage(0)
                return 0
            return user32.DefWindowProcW(hwnd, msg, wparam, lparam)

        self._wndproc_ref = WNDPROC(_wndproc)
        wc = WNDCLASSEXW()
        wc.cbSize = ctypes.sizeof(WNDCLASSEXW)
        wc.lpfnWndProc = self._wndproc_ref
        wc.hInstance = hinst
        wc.lpszClassName = class_name
        user32.RegisterClassExW(ctypes.byref(wc))

        self._hwnd = user32.CreateWindowExW(
            0, class_name, "Antigravity Quota Guard", 0,
            0, 0, 0, 0, None, None, hinst, None,
        )
        if not self._hwnd:
            self._ready.set()
            return

        self._apply_nid(NIM_ADD)
        self._ready.set()

        msg = wt.MSG()
        while user32.GetMessageW(ctypes.byref(msg), None, 0, 0) > 0:
            user32.TranslateMessage(ctypes.byref(msg))
            user32.DispatchMessageW(ctypes.byref(msg))

        for hicon in self._icons.values():
            user32.DestroyIcon(hicon)
        self._icons.clear()
