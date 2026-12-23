;; One fresh instance per callback. Return the delivered JSON so tests can
;; observe the actual output of the caller's onWebSocket export.
(component
  (core module $module
    (memory (export "memory") 2)
    (func (export "realloc") (param i32 i32 i32 i32) (result i32)
      i32.const 16)
    (func (export "receive") (param $ptr i32) (param $len i32) (result i32)
      (i32.store (i32.const 0) (local.get $ptr))
      (i32.store (i32.const 4) (local.get $len))
      i32.const 0))
  (core instance $i (instantiate $module))
  (func (export "receive") (param "event" string) (result string)
    (canon lift (core func $i "receive")
      (memory (core memory $i "memory")) (realloc (core func $i "realloc")))))
