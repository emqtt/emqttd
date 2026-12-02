The rule SQL functions `term_encode` and `term_decode` are removed.

They converted a value to and from the Erlang external term format. A rule that applied `term_decode` to data from a client gave the bytes of that client to the Erlang term decoder. A rule that calls either function now fails with `sql_function_not_supported`.

Use `json_encode` and `json_decode` to pass a structured value through a message, and `base64_encode` and `base64_decode` to carry arbitrary bytes.
