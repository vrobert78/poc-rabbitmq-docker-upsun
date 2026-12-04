<?php

namespace App\Controller;

use App\Verification\SuperStreamVerifier;
use App\Verification\VerifyOptions;
use Symfony\Bundle\FrameworkBundle\Controller\AbstractController;
use Symfony\Component\HttpFoundation\JsonResponse;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Routing\Attribute\Route;
use Symfony\Component\Routing\Generator\UrlGeneratorInterface;

final class StatusController extends AbstractController
{
    public function __construct(
        private readonly SuperStreamVerifier $verifier,
        private readonly StatusAccess $access,
    ) {
    }

    /** Connectivity probe: is the broker reachable from this app container, with streams enabled? */
    #[Route('/', name: 'status', methods: ['GET'])]
    public function status(Request $request): JsonResponse
    {
        $this->denyUnlessAllowed($request);

        return $this->report($this->verifier->probe(), [
            'full verification' => $this->generateUrl('verify', [], UrlGeneratorInterface::ABSOLUTE_URL),
        ]);
    }

    /** Full super stream verification on a throwaway super stream (about 10 seconds). */
    #[Route('/verify', name: 'verify', methods: ['GET'])]
    public function verify(Request $request): JsonResponse
    {
        $this->denyUnlessAllowed($request);
        set_time_limit(120);

        return $this->report($this->verifier->verify(new VerifyOptions(superStream: 'poc-http-'.bin2hex(random_bytes(3)))));
    }

    /** 404 rather than 401: without the token, the endpoints do not exist. */
    private function denyUnlessAllowed(Request $request): void
    {
        if (!$this->access->allows($request)) {
            throw $this->createNotFoundException();
        }
    }

    /**
     * @param list<\App\Verification\CheckResult> $results
     * @param array<string, string>               $links
     */
    private function report(array $results, array $links = []): JsonResponse
    {
        $failed = SuperStreamVerifier::hasFailures($results);

        $response = new JsonResponse(
            ['ok' => !$failed, 'checks' => $results] + ([] === $links ? [] : ['links' => $links]),
            $failed ? Response::HTTP_SERVICE_UNAVAILABLE : Response::HTTP_OK,
        );

        return $response->setEncodingOptions(\JSON_PRETTY_PRINT | \JSON_UNESCAPED_SLASHES | \JSON_UNESCAPED_UNICODE);
    }
}
