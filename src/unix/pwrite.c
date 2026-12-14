#include <string.h>
#include <caml/mlvalues.h>
#include <caml/memory.h>
#include <caml/fail.h>
#include <caml/signals.h>
#include <caml/unixsupport.h>

/* Raise [Invalid_argument] unless [len] bytes from [buf_off] are within
   [v_buf]. */
static void check_bounds(value v_buf, intnat buf_off, intnat len)
{
  mlsize_t buf_len = caml_string_length(v_buf);
  if (buf_off < 0 || len < 0 || (mlsize_t)buf_off > buf_len
      || (mlsize_t)len > buf_len - (mlsize_t)buf_off)
    caml_invalid_argument("Index_unix.Syscalls.pwrite");
}

CAMLprim value caml_index_pwrite_int
(value v_fd, value v_fd_off, value v_buf, value v_buf_off, value v_len)
{
  CAMLparam5(v_fd, v_fd_off, v_buf, v_buf_off, v_len);

  ssize_t ret;
  size_t fd = Int_val(v_fd);
  size_t fd_off = Long_val(v_fd_off);
  intnat buf_off = Long_val(v_buf_off);
  intnat len = Long_val(v_len);

  check_bounds(v_buf, buf_off, len);
  size_t numbytes = (len > UNIX_BUFFER_SIZE) ? UNIX_BUFFER_SIZE : len;
  ret = pwrite(fd, &Byte(v_buf, buf_off), numbytes, fd_off);

  if (ret == -1) uerror("write", Nothing);

  CAMLreturn(Val_long(ret));
}

CAMLprim value caml_index_pwrite_int64
(value v_fd, value v_fd_off, value v_buf, value v_buf_off, value v_len)
{
  CAMLparam5(v_fd, v_fd_off, v_buf, v_buf_off, v_len);

  ssize_t ret;
  size_t fd = Int_val(v_fd);
  size_t fd_off = Int64_val(v_fd_off);
  intnat buf_off = Long_val(v_buf_off);
  intnat len = Long_val(v_len);

  check_bounds(v_buf, buf_off, len);
  size_t numbytes = (len > UNIX_BUFFER_SIZE) ? UNIX_BUFFER_SIZE : len;
  ret = pwrite(fd, &Byte(v_buf, buf_off), numbytes, fd_off);

  if (ret == -1) uerror("write", Nothing);

  CAMLreturn(Val_long(ret));
}
